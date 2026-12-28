#include <ydb/core/kqp/common/compilation/events.h>
#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/kqp/ut/common/kqp_ut_common.h>
#include <ydb/core/kqp/tracing/test_util/kqp_trace_test_helpers.h>
#include <ydb/core/kqp/tracing/kqp_query_rendering.h>
#include <ydb/core/kqp/tracing/kqp_execution_rendering.h>
#include <ydb/core/kqp/tracing/kqp_compile_trace.h>
#include <ydb/core/kqp/gateway/kqp_gateway.h>
#include <ydb/core/kqp/gateway/kqp_metadata_loader.h>
#include <ydb/core/statistics/events.h>
#include <ydb/core/statistics/service/service.h>
#include <ydb/core/kqp/node_service/kqp_node_service.h>
#include <ydb/core/kqp/executer_actor/kqp_executer.h>
#include <ydb/core/kqp/rm_service/kqp_snapshot_manager.h>
#include <ydb/core/grpc_services/cancelation/cancelation_event.h>
#include <ydb/core/protos/kqp_stats.pb.h>
#include <ydb/core/testlib/test_client.h>
#include <ydb/core/tx/datashard/ut_common/datashard_ut_common.h>
#include <ydb/core/tx/long_tx_service/public/events.h>
#include <ydb/core/tx/tx_proxy/proxy.h>
#include <ydb/core/base/tablet_pipecache.h>
#include <ydb/library/actors/wilson/test_util/fake_wilson_uploader.h>
#include <ydb/library/actors/wilson/wilson_uploader.h>
#include <ydb/library/wilson_ids/wilson.h>
#include <ydb/library/yql/dq/actors/compute/dq_compute_actor.h>

#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/draft/ydb_scripting.h>

#include <library/cpp/testing/unittest/registar.h>

#include <algorithm>
#include <functional>
#include <optional>
#include <ranges>
#include <set>
#include <util/folder/dirut.h>

namespace NKikimr {
using namespace Tests;
using namespace NWilson;
using namespace NKqp::NTest;

Y_UNIT_TEST_SUITE(TKqpQueryTrace) {
    std::tuple<TTestActorRuntime&, TServer::TPtr, TActorId> CreateServer(ui32 nodes = 1,
            NKikimrConfig::TAppConfig config = {}) {
        TPortManager pm;
        TServerSettings settings(pm.GetPort(2134));
        settings.SetDomainName("Root").SetUseRealThreads(false).SetNodeCount(nodes).SetAppConfig(config);
        if (config.GetTableServiceConfig().GetSpillingServiceConfig().GetLocalFileConfig().GetEnable()) {
            NKikimrKqp::TKqpSetting spilling;
            spilling.SetName("_KqpEnableSpilling");
            spilling.SetValue("true");
            settings.SetEnableKqpSpilling(true).SetKqpSettings({spilling});
        }
        TServer::TPtr server = new TServer(settings);
        auto& runtime = *server->GetRuntime();
        const auto sender = runtime.AllocateEdgeActor();
        InitRoot(server, sender);
        return {runtime, server, sender};
    }

    TFakeWilsonUploader* RegisterUploader(TTestActorRuntime& runtime) {
        auto* uploader = new TFakeWilsonUploader();
        const auto id = runtime.Register(uploader, 0);
        for (ui32 node = 0; node < runtime.GetNodeCount(); ++node) {
            runtime.RegisterService(MakeWilsonUploaderId(), id, node);
        }
        if (!runtime.IsRealThreads()) {
            runtime.SimulateSleep(TDuration::Seconds(10));
        }
        return uploader;
    }

    TTraceSnapshot WaitForQueryTrace(TTestActorRuntime& runtime, TStringBuf sql,
            NKikimrKqp::EQueryType type, std::initializer_list<TStringBuf> requiredSpans) {
        const auto deadline = TInstant::Now() + TDuration::Seconds(30);
        TTraceSnapshot snapshot;
        do {
            auto promise = NThreading::NewPromise<std::vector<TTraceSnapshot::TOtelSpan>>();
            runtime.GetActorSystem(0)->Send(MakeWilsonUploaderId(), NActors::NewEvent<TFakeWilsonUploader::TEvGetSnapshot>(promise));
            UNIT_ASSERT_C(promise.GetFuture().Wait(deadline - TInstant::Now()), "Uploader did not return a snapshot");
            const auto& spans = promise.GetFuture().GetValueSync();
            const auto query = std::ranges::find_if(spans, [&](const auto& span) {
                const auto* text = FindAttribute(span, "db.query.text");
                const auto* queryType = FindAttribute(span, "ydb.query.type");
                return span.name() == "Query session" && text && text->value().string_value() == sql
                    && queryType && queryType->value().string_value() == NKikimrKqp::EQueryType_Name(type);
            });
            if (query != spans.end()) {
                snapshot = {};
                for (const auto& span : spans) {
                    if (span.trace_id() == query->trace_id()) {
                        snapshot.AddSpan(span);
                    }
                }
                if (std::ranges::all_of(requiredSpans, [&](TStringBuf name) { return FindSpan(snapshot, name); })
                        && snapshot.BuildTraceTrees()) {
                    return snapshot;
                }
            }
            Sleep(TDuration::MilliSeconds(10));
        } while (TInstant::Now() < deadline);
        UNIT_FAIL("Query trace did not complete: " << sql << "; " << snapshot.PrintTraces());
        return {};
    }

    NKikimrKqp::TEvQueryResponse ExecRequest(TTestActorRuntime& runtime, TActorId sender,
            THolder<NKqp::TEvKqp::TEvQueryRequest> request, ui8 level = 15,
            Ydb::StatusIds::StatusCode status = Ydb::StatusIds::SUCCESS, ui32 proxyNode = 0) {
        ActorIdToProto(sender, request->Record.MutableRequestActorId());
        NWilson::TTraceId traceId;
        if (level) {
            traceId = NWilson::TTraceId::NewTraceId(level, 4095);
        }
        runtime.Send(new IEventHandle(NKqp::MakeKqpProxyID(runtime.GetNodeId(proxyNode)), sender,
            request.Release(), 0, 0, nullptr, std::move(traceId)));
        while (true) {
            TAutoPtr<IEventHandle> handle;
            auto replies = runtime.GrabEdgeEventsRethrow<NKqp::TEvKqp::TEvQueryResponse,
                NKqp::TEvKqpExecuter::TEvStreamData>(handle);
            if (auto* response = std::get<NKqp::TEvKqp::TEvQueryResponse*>(replies)) {
                UNIT_ASSERT_VALUES_EQUAL_C(response->Record.GetYdbStatus(), status, response->Record.DebugString());
                auto result = std::move(response->Record);
                runtime.SimulateSleep(TDuration::Seconds(1));
                return result;
            }
            const auto& data = std::get<NKqp::TEvKqpExecuter::TEvStreamData*>(replies)->Record;
            auto ack = MakeHolder<NKqp::TEvKqpExecuter::TEvStreamDataAck>(data.GetSeqNo(), data.GetChannelId());
            ack->Record.SetFreeSpace(1 << 20);
            runtime.Send(new IEventHandle(handle->Sender, sender, ack.Release()));
        }
    }

    void ExecSQL(TTestActorRuntime& runtime, TActorId sender, const TString& sql,
            ui8 level = 15, Ydb::StatusIds::StatusCode status = Ydb::StatusIds::SUCCESS,
            const TString& session = {}, ui32 proxyNode = 0,
            NKikimrKqp::EQueryType type = NKikimrKqp::QUERY_TYPE_SQL_DML, bool keepInCache = false) {
        auto request = MakeSQLRequest(sql, type != NKikimrKqp::QUERY_TYPE_SQL_DDL);
        request->Record.MutableRequest()->SetType(type);
        if (type == NKikimrKqp::QUERY_TYPE_SQL_SCAN) {
            request->Record.MutableRequest()->ClearTxControl();
        }
        if (session) {
            request->Record.MutableRequest()->SetSessionId(session);
        }
        request->Record.MutableRequest()->MutableQueryCachePolicy()->set_keep_in_cache(keepInCache);
        ExecRequest(runtime, sender, std::move(request), level, status, proxyNode);
    }

    TString CreateSession(TTestActorRuntime& runtime, TActorId sender, NKikimrKqp::EQueryType type) {
        runtime.Send(new IEventHandle(NKqp::MakeKqpProxyID(runtime.GetNodeId()), sender,
            new NKqp::TEvKqp::TEvCreateSessionRequest()));
        auto created = runtime.GrabEdgeEventRethrow<NKqp::TEvKqp::TEvCreateSessionResponse>(sender);
        UNIT_ASSERT_VALUES_EQUAL(created->Get()->Record.GetYdbStatus(), Ydb::StatusIds::SUCCESS);
        const auto sessionId = created->Get()->Record.GetResponse().GetSessionId();
        if (type == NKikimrKqp::QUERY_TYPE_SQL_GENERIC_QUERY) {
            auto attach = MakeHolder<NKqp::TEvKqp::TEvPingSessionRequest>();
            auto& request = *attach->Record.MutableRequest();
            request.SetSessionId(sessionId);
            ActorIdToProto(sender, request.MutableExtSessionCtrlActorId());
            runtime.Send(new IEventHandle(NKqp::MakeKqpProxyID(runtime.GetNodeId()), sender,
                attach.Release()));
            auto attached = runtime.GrabEdgeEventRethrow<NKqp::TEvKqp::TEvPingSessionResponse>(sender);
            UNIT_ASSERT_VALUES_EQUAL(attached->Get()->Record.GetStatus(), Ydb::StatusIds::SUCCESS);
        }
        return sessionId;
    }

    Y_UNIT_TEST(CancellationCorrelationIsAbsentWithoutDetailedTracing) {
        auto [runtime, server, sender] = CreateServer(2);
        auto* uploader = RegisterUploader(runtime);
        Y_UNUSED(uploader);
        const auto cancellationActor = runtime.AllocateEdgeActor(0);
        const auto session = CreateSession(runtime, sender, NKikimrKqp::QUERY_TYPE_SQL_DML);
        for (const ui32 requestNode : {0u, 1u}) {
            for (const ui8 level : {0, 9, 10, 15}) {
                ui32 subscriptions = 0;
                const auto observer = runtime.AddObserver<NGRpcService::TEvSubscribeGrpcCancel>(
                    [&](NGRpcService::TEvSubscribeGrpcCancel::TPtr& ev) {
                        ++subscriptions;
                        const auto& record = ev->Get()->Record;
                        UNIT_ASSERT_VALUES_EQUAL(record.HasRequestId(), level >= 10);
                        UNIT_ASSERT_VALUES_EQUAL(ev->Cookie, record.GetRequestId());
                        const auto subscriber = ActorIdFromProto(record.GetSubscriber());
                        NGRpcService::TEvSubscribeGrpcCancel legacy(subscriber);
                        if (level < 10) {
                            UNIT_ASSERT_VALUES_EQUAL(record.ByteSizeLong(), legacy.Record.ByteSizeLong());
                            NGRpcService::TEvClientLost finish(0);
                            UNIT_ASSERT(!finish.Record.HasRequestId());
                            UNIT_ASSERT_VALUES_EQUAL(finish.Record.ByteSizeLong(), 0u);
                        } else {
                            UNIT_ASSERT(record.GetRequestId());
                            UNIT_ASSERT(record.ByteSizeLong() > legacy.Record.ByteSizeLong());
                            NGRpcService::TEvClientLost finish(record.GetRequestId());
                            UNIT_ASSERT_VALUES_EQUAL(finish.Record.GetRequestId(), record.GetRequestId());
                        }
                        // This edge actor models the RPC subscription endpoint.
                        ev.Reset();
                    });
                auto request = MakeSQLRequest("SELECT 1;", true);
                request->Record.MutableRequest()->SetSessionId(session);
                request->Record.MutableRequest()->SetKeepSession(true);
                ActorIdToProto(cancellationActor, request->Record.MutableCancelationActor());
                ExecRequest(runtime, sender, std::move(request), level,
                    Ydb::StatusIds::SUCCESS, requestNode);
                UNIT_ASSERT_VALUES_EQUAL(subscriptions, 1u);
            }
        }
    }

    Y_UNIT_TEST(SnapshotAcquisitionHasASeparateDetailedSpan) {
        auto [runtime, server, sender] = CreateServer();
        auto* uploader = RegisterUploader(runtime);
        for (const ui8 level : {0, 9, 10}) {
            ClearUploader(*uploader);
            const auto manager = runtime.Register(NKqp::CreateKqpSnapshotManager("/Root", TDuration::Seconds(30)));
            runtime.SimulateSleep(TDuration::MilliSeconds(1));
            auto trace = level ? TTraceId::NewTraceId(level, 4095) : TTraceId();
            runtime.Send(new IEventHandle(manager, sender,
                new NKqp::TEvKqpSnapshot::TEvCreateSnapshotRequest(TVector<TTableId>{}, 17),
                0, 0, nullptr, std::move(trace)));
            const auto response = runtime.GrabEdgeEventRethrow<NKqp::TEvKqpSnapshot::TEvCreateSnapshotResponse>(sender);
            UNIT_ASSERT_VALUES_EQUAL(response->Cookie, 17u);
            UNIT_ASSERT_VALUES_EQUAL(static_cast<int>(response->Get()->Status), static_cast<int>(NKikimrIssues::TStatusIds::SUCCESS));
            runtime.SimulateSleep(TDuration::Seconds(1));
            const auto* span = FindSpan(*uploader, "Snapshot acquisition");
            UNIT_ASSERT_VALUES_EQUAL(bool(span), level >= 10);
            if (span) {
                UNIT_ASSERT_VALUES_EQUAL(span->events_size(), 4);
                UNIT_ASSERT_VALUES_EQUAL(span->events(0).name(), "request received");
                UNIT_ASSERT_VALUES_EQUAL(span->events(1).name(), "acquire dispatched");
                UNIT_ASSERT_VALUES_EQUAL(span->events(2).name(), "acquire result received");
                UNIT_ASSERT_VALUES_EQUAL(span->events(3).name(), "response dispatched");
                UNIT_ASSERT(FindAttribute(*span, "ydb.snapshot.step"));
                UNIT_ASSERT(!FindAttribute(*span, "database"));
            }
        }
    }

    Y_UNIT_TEST(SnapshotBatchLinksCoalescedRequests) {
        auto [runtime, server, sender] = CreateServer();
        auto* uploader = RegisterUploader(runtime);
        const auto service = NLongTxService::MakeLongTxServiceID(runtime.GetNodeId());
        const TActorId requesters[] = {sender, runtime.AllocateEdgeActor()};
        ui64 cookie = 0;
        for (const auto requester : requesters) {
            runtime.Send(new IEventHandle(service, requester,
                new NLongTxService::TEvLongTxService::TEvAcquireReadSnapshot("/Root"),
                0, ++cookie, nullptr, TTraceId::NewTraceId(11, 4095)));
        }
        for (const auto requester : requesters) {
            const auto response = runtime.GrabEdgeEventRethrow<NLongTxService::TEvLongTxService::TEvAcquireReadSnapshotResult>(requester);
            UNIT_ASSERT_VALUES_EQUAL(response->Get()->Status, Ydb::StatusIds::SUCCESS);
        }
        runtime.SimulateSleep(TDuration::Seconds(1));
        size_t requests = 0;
        size_t batches = 0;
        for (const auto& span : uploader->Spans) {
            if (span.name() == "Snapshot request queue") {
                ++requests;
                UNIT_ASSERT_VALUES_EQUAL(span.links_size(), 1);
            } else if (span.name() == "Acquire snapshot batch") {
                ++batches;
                UNIT_ASSERT_VALUES_EQUAL(span.links_size(), 2);
                UNIT_ASSERT_VALUES_EQUAL(FindAttribute(span, "ydb.snapshot.request_count")->value().int_value(), 2);
            }
        }
        UNIT_ASSERT_VALUES_EQUAL(requests, 2u);
        UNIT_ASSERT_VALUES_EQUAL(batches, 1u);
        UNIT_ASSERT(FindSpan(*uploader, "Resolve snapshot coordinators"));
        UNIT_ASSERT(FindSpan(*uploader, "Wait for Coordinator read step"));
    }

    Y_UNIT_TEST(DistributedWriteHasDatashardPipeline) {
        auto [runtime, server, sender] = CreateServer();
        CreateShardedTable(server, sender, "/Root", "table-1", 2, false);
        auto* uploader = RegisterUploader(runtime);
        for (ui8 level : {0, 11, 12}) {
            ClearUploader(*uploader);
            ExecSQL(runtime, sender,
                "UPSERT INTO `/Root/table-1` (key, value) VALUES (1u, 10u), (4000000000u, 20u);", level);
            const auto* pipeline = FindSpan(*uploader, "Datashard pipeline");
            UNIT_ASSERT_VALUES_EQUAL(bool(pipeline), level >= 12);
            if (pipeline) {
                UNIT_ASSERT(FindAttribute(*pipeline, "ydb.tx_id"));
                bool selected = false;
                bool planReady = false;
                bool executionStarted = false;
                bool executionReturned = false;
                for (const auto& event : pipeline->events()) {
                    selected |= event.name() == "operation selected";
                    executionStarted |= event.name() == "unit execution started";
                    if (event.name() == "unit execution returned") {
                        executionReturned = true;
                        UNIT_ASSERT(std::ranges::any_of(event.attributes(), [](const auto& attribute) {
                            return attribute.key() == "execution_status";
                        }));
                    }
                    planReady |= event.name() == "plan queue: ready candidate" || event.name() == "plan queue: ready";
                }
                UNIT_ASSERT(selected);
                UNIT_ASSERT(planReady);
                UNIT_ASSERT(executionStarted && executionReturned);
            }
        }
    }

    Y_UNIT_TEST(DistributedWriteHasCoordinatorPlanLifecycle) {
        auto [runtime, server, sender] = CreateServer();
        CreateShardedTable(server, sender, "/Root", "table-1", 2, false);
        auto* uploader = RegisterUploader(runtime);
        for (ui8 level : {10, 11}) {
            ClearUploader(*uploader);
            ExecSQL(runtime, sender,
                "UPSERT INTO `/Root/table-1` (key, value) VALUES (1u, 10u), (4000000000u, 20u);", level);
            const auto* plan = FindSpan(*uploader, "Coordinator plan lifecycle");
            UNIT_ASSERT_VALUES_EQUAL(bool(plan), level >= 11);
            if (plan) {
                UNIT_ASSERT(FindAttribute(*plan, "ydb.plan.participant_count")->value().int_value() >= 2);
                UNIT_ASSERT_VALUES_EQUAL(FindAttribute(*plan, "ydb.plan.end_boundary")->value().string_value(),
                    "all_plan_acknowledgments_received");
            }
        }
    }

    Y_UNIT_TEST(CommonTreeIncludesKqpAndDatashard) {
        auto [runtime, server, sender] = CreateServer();
        CreateShardedTable(server, sender, "/Root", "table-1", 1, false);
        ExecSQL(runtime, sender, "UPSERT INTO `/Root/table-1` (key, value) VALUES (1, 100);", 0);
        auto* uploader = RegisterUploader(runtime);
        ExecSQL(runtime, sender, "SELECT SUM(value) FROM `/Root/table-1` WHERE key > 0u;");
        UNIT_ASSERT(uploader->BuildTraceTrees());
        UNIT_ASSERT_VALUES_EQUAL(uploader->Traces.size(), 1u);
        AssertDescendant(*uploader, "Query session", "Query Proxy");
        AssertDescendant(*uploader, "Compile query", "Get query plan");
        AssertDescendant(*uploader, "Load metadata", "Compile query");
        AssertDescendant(*uploader, "Task: ", "Execute plan");
        AssertDescendant(*uploader, "Task: ", "Stage: ");
        AssertDescendant(*uploader, "Stage: ", "Run tasks");
        AssertDescendant(*uploader, "Run tasks", "Execute plan");
        AssertDescendant(*uploader, "Datashard.Read", "Read shard");
        AssertDescendant(*uploader, "Read shard", "Read table");
        AssertDescendant(*uploader, "Datashard.Unit", "Datashard.Read");
        AssertDescendant(*uploader, "Read table", "Task: ");
        AssertStatus(*uploader, "Query session", NTraceProto::Status::STATUS_CODE_OK);
        const auto* query = FindSpan(*uploader, "Query session");
        UNIT_ASSERT_VALUES_EQUAL_C(FindAttribute(*query, "db.operation.name")->value().string_value(), "SELECT", query->DebugString());
        UNIT_ASSERT_VALUES_EQUAL(FindAttribute(*query, "db.namespace")->value().string_value(), "/Root");
        UNIT_ASSERT(FindAttribute(*query, "ydb.cpu_us"));
        UNIT_ASSERT(FindAttribute(*query, "ydb.wait_us"));
        UNIT_ASSERT(FindAttribute(*query, "ydb.spilled_bytes"));
        UNIT_ASSERT(FindAttribute(*query, "ydb.spilled_bytes_available"));
        UNIT_ASSERT_VALUES_EQUAL(FindAttribute(*query, "ydb.code.component")->value().string_value(), "KQP");
        UNIT_ASSERT_VALUES_EQUAL(FindAttribute(*FindSpan(*uploader, "Query Proxy"), "ydb.code.component")->value().string_value(), "KQP");
        const auto* run = FindSpan(*uploader, "Run tasks");
        UNIT_ASSERT_VALUES_EQUAL(FindAttribute(*run, "ydb.phase")->value().string_value(), "RunTasks");
        UNIT_ASSERT_VALUES_EQUAL(FindAttribute(*run, "ydb.code.component")->value().string_value(), "DqExecution");
        const auto* resolve = FindSpan(*uploader, "Resolve tables");
        UNIT_ASSERT_VALUES_EQUAL(FindAttribute(*resolve, "ydb.phase")->value().string_value(), "ResolveTables");
        UNIT_ASSERT_VALUES_EQUAL(FindAttribute(*resolve, "ydb.actor.type")->value().string_value(), "TKqpTableResolver");
        UNIT_ASSERT_VALUES_EQUAL(FindAttribute(*resolve, "ydb.code.component")->value().string_value(), "KqpExecuter.Prepare");
        const auto* partitioning = FindSpan(*uploader, "Partitioning");
        UNIT_ASSERT(partitioning);
        UNIT_ASSERT_VALUES_EQUAL(FindAttribute(*partitioning, "ydb.phase")->value().string_value(), "ResolvePartitioning");
        UNIT_ASSERT_VALUES_EQUAL(FindAttribute(*partitioning, "ydb.peer.actor.type")->value().string_value(), "SchemeCache");
        const auto* read = FindSpan(*uploader, "Read shard");
        UNIT_ASSERT_VALUES_EQUAL(FindAttribute(*read, "ydb.code.component")->value().string_value(), "KqpShardRead");
        UNIT_ASSERT_VALUES_EQUAL(FindAttribute(*read, "ydb.peer.actor.type")->value().string_value(), "DataShard");
        const auto* shard = FindSpan(*uploader, "Datashard.Read");
        UNIT_ASSERT(FindAttribute(*shard, "Shard"));
        UNIT_ASSERT(!std::ranges::empty(StageSpans(*uploader)));
        UNIT_ASSERT(FindAttribute(*FindSpan(*uploader, "Task: "), "ydb.task_id"));
        UNIT_ASSERT(!FindSpan(*uploader, "Session.query.QUERY_ACTION_EXECUTE"));
        UNIT_ASSERT(!FindSpan(*uploader, "ComputeActor lifecycle"));
        const auto* taskTrace = FindSpan(*uploader, "Task: ");
        const auto* boundary = FindAttribute(*taskTrace, "ydb.compute.end_boundary");
        UNIT_ASSERT(boundary);
        UNIT_ASSERT_VALUES_EQUAL(boundary->value().string_value(), "final_report");
        UNIT_ASSERT(FindAttribute(*taskTrace, "ydb.compute.cleanup_us"));
        const auto* handler = FindSpan(*uploader, "Compute resume handler");
        UNIT_ASSERT(handler);
        UNIT_ASSERT(FindAttribute(*handler, "ydb.handler.wall_us"));
        UNIT_ASSERT(FindAttribute(*handler, "ydb.handler.thread_cpu_us"));
    }

    Y_UNIT_TEST(ReadResultHandoffFollowsDatashardReplies) {
        auto [runtime, server, sender] = CreateServer();
        CreateShardedTable(server, sender, "/Root", "table-1", 1, false);
        ExecSQL(runtime, sender,
            "UPSERT INTO `/Root/table-1` (key, value) VALUES (1u, 100u), (2u, 200u), (3u, 300u);", 0);
        auto* uploader = RegisterUploader(runtime);

        // Force several replies from the same DataShard iterator.
        const auto reads = runtime.AddObserver<TEvDataShard::TEvRead>([](auto& ev) {
            ev->Get()->Record.SetMaxRows(1);
        });
        const auto acks = runtime.AddObserver<TEvDataShard::TEvReadAck>([](auto& ev) {
            ev->Get()->Record.SetMaxRows(1);
        });
        using TReply = std::tuple<TString, i64, i64>;
        std::set<TReply> replies;
        const auto results = runtime.AddObserver<TEvDataShard::TEvReadResult>([&](auto& ev) {
            if (ev->Get()->GetRowsCount() > 0 && ev->TraceId) {
                const auto& record = ev->Get()->Record;
                replies.emplace(TString(static_cast<const char*>(ev->TraceId.GetSpanIdPtr()),
                    ev->TraceId.GetSpanIdSize()), record.GetReadId(), record.GetSeqNo());
            }
        });

        const TString sql = "SELECT SUM(value) FROM `/Root/table-1` WHERE key > 0u;";
        ExecSQL(runtime, sender, sql, TWilsonTablet::TabletDetailed - 1);
        UNIT_ASSERT_VALUES_EQUAL(replies.size(), 3u);
        UNIT_ASSERT(FindSpan(*uploader, "Read table"));
        UNIT_ASSERT(!FindSpan(*uploader, "Read table: hand off shard result"));
        ClearUploader(*uploader);
        replies.clear();

        ExecSQL(runtime, sender, sql, TWilsonTablet::TabletDetailed);
        UNIT_ASSERT(uploader->BuildTraceTrees());
        UNIT_ASSERT_VALUES_EQUAL(replies.size(), 3u);

        for (const auto& handoff : uploader->Spans) {
            if (handoff.name() != "Read table: hand off shard result") {
                continue;
            }
            const auto* send = FindParent(*uploader, handoff);
            UNIT_ASSERT(send);
            UNIT_ASSERT_VALUES_EQUAL(send->name(), "Datashard.SendWithConfirmedReadOnlyLease");
            const auto* datashard = FindParent(*uploader, *send);
            UNIT_ASSERT(datashard);
            UNIT_ASSERT_VALUES_EQUAL(datashard->name(), "Datashard.Read");
            const auto* readId = FindAttribute(handoff, "ydb.read_id");
            const auto* seqNo = FindAttribute(handoff, "ydb.read_seq_no");
            UNIT_ASSERT(readId && seqNo);
            UNIT_ASSERT_VALUES_EQUAL(replies.erase({send->span_id(), readId->value().int_value(),
                seqNo->value().int_value()}), 1u);
            UNIT_ASSERT(send->start_time_unix_nano() <= handoff.start_time_unix_nano());
            UNIT_ASSERT(handoff.start_time_unix_nano() <= handoff.end_time_unix_nano());
            UNIT_ASSERT_VALUES_EQUAL(static_cast<int>(handoff.status().code()),
                static_cast<int>(NTraceProto::Status::STATUS_CODE_OK));
        }
        UNIT_ASSERT(replies.empty());
    }

    Y_UNIT_TEST(ReadResultHandoffReportsItsSpanLimit) {
        auto [runtime, server, sender] = CreateServer();
        CreateShardedTable(server, sender, "/Root", "table-1", 1, false);
        TStringBuilder fill;
        fill << "UPSERT INTO `/Root/table-1` (key, value) VALUES ";
        for (ui32 key = 0; key < 40; ++key) {
            fill << (key ? "," : "") << "(" << key << "u,1u)";
        }
        fill << ";";
        ExecSQL(runtime, sender, fill, 0);
        auto* uploader = RegisterUploader(runtime);
        const auto reads = runtime.AddObserver<TEvDataShard::TEvRead>([](auto& ev) { ev->Get()->Record.SetMaxRows(1); });
        const auto acks = runtime.AddObserver<TEvDataShard::TEvReadAck>([](auto& ev) { ev->Get()->Record.SetMaxRows(1); });
        ExecSQL(runtime, sender, "SELECT SUM(value) FROM `/Root/table-1`;", 12);
        const auto* read = FindSpan(*uploader, "Read table");
        UNIT_ASSERT(read);
        UNIT_ASSERT_VALUES_EQUAL(FindAttribute(*read, "ydb.handoff.spans_recorded")->value().int_value(), 32);
        UNIT_ASSERT(FindAttribute(*read, "ydb.handoff.spans_dropped")->value().int_value() > 0);
        UNIT_ASSERT(FindAttribute(*read, "ydb.handoff.truncated")->value().bool_value());
    }

    Y_UNIT_TEST(CommonLevelsAndDisabledTracing) {
        auto [runtime, server, sender] = CreateServer();
        CreateShardedTable(server, sender, "/Root", "table-1", 1, false);
        auto* uploader = RegisterUploader(runtime);
        const TString sql = "SELECT * FROM `/Root/table-1` WHERE key = 1u;";
        ExecSQL(runtime, sender, sql, 0);
        UNIT_ASSERT(uploader->Spans.empty());
        ExecSQL(runtime, sender, sql, TComponentTracingLevels::TQueryProcessor::TopLevel);
        const auto* query = FindSpan(*uploader, "Query session");
        UNIT_ASSERT(query);
        UNIT_ASSERT(!FindAttribute(*query, "ydb.wait_us"));
        UNIT_ASSERT(!FindAttribute(*query, "ydb.spilled_bytes"));
        ClearUploader(*uploader);
        ExecSQL(runtime, sender, sql, TComponentTracingLevels::TQueryProcessor::Basic);
        UNIT_ASSERT(uploader->BuildTraceTrees());
        UNIT_ASSERT(FindSpan(*uploader, "Execute plan"));
        AssertDescendant(*uploader, "Task: ", "Execute plan");
        AssertDescendant(*uploader, "Read table", "Task: ");
        UNIT_ASSERT(!FindSpan(*uploader, "Run tasks"));
        UNIT_ASSERT(!FindSpan(*uploader, "ComputeActor lifecycle"));
        UNIT_ASSERT(!FindSpan(*uploader, "Compute resume handler"));
        UNIT_ASSERT(std::ranges::empty(StageSpans(*uploader)));
        UNIT_ASSERT(!FindSpan(*uploader, "Load metadata"));
        ClearUploader(*uploader);
        ExecSQL(runtime, sender, sql, TComponentTracingLevels::TQueryProcessor::Detailed);
        UNIT_ASSERT(uploader->BuildTraceTrees());
        AssertDescendant(*uploader, "Task: ", "Stage: ");
        AssertDescendant(*uploader, "Stage: ", "Run tasks");
        UNIT_ASSERT(FindSpan(*uploader, "Resolve tables"));
    }

    Y_UNIT_TEST(TracingKeepsBasicExecutionStats) {
        auto [runtime, server, sender] = CreateServer();
        CreateShardedTable(server, sender, "/Root", "table-1", 1, false);
        auto* uploader = RegisterUploader(runtime);
        ui32 requests = 0;
        const auto observer = runtime.AddObserver<NKqp::TEvKqpNode::TEvStartKqpTasksRequest>(
            [&](NKqp::TEvKqpNode::TEvStartKqpTasksRequest::TPtr& ev) {
                ++requests;
                UNIT_ASSERT_VALUES_EQUAL(static_cast<int>(ev->Get()->Record.GetRuntimeSettings().GetStatsMode()),
                    static_cast<int>(NYql::NDqProto::DQ_STATS_MODE_BASIC));
            });
        ExecSQL(runtime, sender, "SELECT SUM(value) FROM `/Root/table-1`;", 15, Ydb::StatusIds::SUCCESS,
            {}, 0, NKikimrKqp::QUERY_TYPE_SQL_SCAN);
        UNIT_ASSERT(requests);
        UNIT_ASSERT(FindSpan(*uploader, "Task: "));
    }

    Y_UNIT_TEST(QueryCpuIncludesExecutionWithoutClientStats) {
        auto [runtime, server, sender] = CreateServer();
        CreateShardedTable(server, sender, "/Root", "table-1", 2, false);
        ExecSQL(runtime, sender,
            "UPSERT INTO `/Root/table-1` (key, value) VALUES (1u, 10u), (4000000000u, 20u);", 0);
        auto* uploader = RegisterUploader(runtime);
        for (const auto type : {NKikimrKqp::QUERY_TYPE_SQL_DML, NKikimrKqp::QUERY_TYPE_SQL_GENERIC_QUERY}) {
            for (const auto mode : {Ydb::Table::QueryStatsCollection::STATS_COLLECTION_NONE,
                    Ydb::Table::QueryStatsCollection::STATS_COLLECTION_BASIC,
                    Ydb::Table::QueryStatsCollection::STATS_COLLECTION_FULL}) {
                for (const ui8 level : {0, 1, 15}) {
                    ClearUploader(*uploader);
                    std::map<TActorId, ui64> taskCpu;
                    const auto observer = runtime.AddObserver<NYql::NDq::TEvDqCompute::TEvState>(
                        [&](NYql::NDq::TEvDqCompute::TEvState::TPtr& ev) {
                            auto& state = ev->Get()->Record;
                            if (state.GetState() == NYql::NDqProto::COMPUTE_STATE_FINISHED && state.GetStats().TasksSize() == 1) {
                                auto& task = *state.MutableStats()->MutableTasks(0);
                                task.SetCpuTimeUs(1000 + task.GetTaskId());
                                taskCpu[ev->Sender] = task.GetCpuTimeUs();
                            }
                        });
                    const auto responses = runtime.AddObserver<NKqp::TEvKqpExecuter::TEvTxResponse>(
                        [&](NKqp::TEvKqpExecuter::TEvTxResponse::TPtr& ev) {
                            if (!level) {
                                NKqpProto::TKqpExecutionExtraStats extra;
                                ev->Get()->Record.GetResponse().GetResult().GetStats().GetExtra().UnpackTo(&extra);
                                UNIT_ASSERT(!extra.HasCpuTimeUs());
                                UNIT_ASSERT(!extra.GetWaitTimeUs());
                                UNIT_ASSERT(!extra.GetSpilledBytes());
                                UNIT_ASSERT(!extra.GetMaxTaskSkew());
                            }
                        });
                    auto request = MakeSQLRequest("SELECT SUM(value) FROM `/Root/table-1` WHERE key > 0u;");
                    request->Record.MutableRequest()->SetType(type);
                    request->Record.MutableRequest()->SetCollectStats(mode);
                    ExecRequest(runtime, sender, std::move(request), level);
                    UNIT_ASSERT(!taskCpu.empty());
                    if (!level) {
                        UNIT_ASSERT(uploader->Spans.empty());
                        continue;
                    }
                    ui64 cpu = 0;
                    for (const auto& [actor, value] : taskCpu) {
                        cpu += value;
                    }
                    const auto* query = FindSpan(*uploader, "Query session");
                    UNIT_ASSERT(query);
                    UNIT_ASSERT_VALUES_EQUAL(FindAttribute(*query, "ydb.cpu_us")->value().int_value(), cpu);
                    UNIT_ASSERT(FindAttribute(*query, "ydb.compile.cpu_us"));
                    UNIT_ASSERT(FindAttribute(*query, "ydb.session.cpu_us"));
                    if (level == 15) {
                        UNIT_ASSERT_VALUES_EQUAL(FindAttribute(*FindSpan(*uploader, "Execute plan"), "ydb.cpu_us")->value().int_value(), cpu);
                    }
                }
            }
        }
    }

    Y_UNIT_TEST_TWIN(TableFreeCpuIsIncludedWithoutClientStats, NewRbo) {
        NKikimrConfig::TAppConfig config;
        config.MutableTableServiceConfig()->SetEnableNewRBO(NewRbo);
        config.MutableTableServiceConfig()->SetEnableFallbackToYqlOptimizer(false);
        auto [runtime, server, sender] = CreateServer(1, config);
        auto* uploader = RegisterUploader(runtime);
        for (const auto type : {NKikimrKqp::QUERY_TYPE_SQL_DML, NKikimrKqp::QUERY_TYPE_SQL_GENERIC_QUERY}) {
            ClearUploader(*uploader);
            auto request = MakeSQLRequest("SELECT ListSum(ListFromRange(0u, 100000u));");
            request->Record.MutableRequest()->SetType(type);
            request->Record.MutableRequest()->SetCollectStats(Ydb::Table::QueryStatsCollection::STATS_COLLECTION_NONE);
            ExecRequest(runtime, sender, std::move(request));
            const auto* query = FindSpan(*uploader, "Query session");
            UNIT_ASSERT(query);
            const auto execution = std::ranges::find_if(uploader->Spans, [&](const auto& span) {
                return span.name() == "Execute plan" && span.trace_id() == query->trace_id()
                    && span.parent_span_id() == query->span_id();
            });
            UNIT_ASSERT_C(execution != uploader->Spans.end(), uploader->PrintTraces());
            UNIT_ASSERT_VALUES_EQUAL(FindAttribute(*execution, "ydb.actor.type")->value().string_value(),
                type == NKikimrKqp::QUERY_TYPE_SQL_DML && !NewRbo ? "TKqpLiteralExecuter" : "DataExecuter");
            const auto cpu = FindAttribute(*execution, "ydb.cpu_us")->value().int_value();
            UNIT_ASSERT_C(cpu > 0, execution->DebugString());
            UNIT_ASSERT_VALUES_EQUAL(FindAttribute(*query, "ydb.cpu_us")->value().int_value(), cpu);
        }
    }

    Y_UNIT_TEST(BatchUpdateAndDeletePreserveStatsWithOptionalTracing) {
        NKikimrConfig::TAppConfig config;
        auto* batchSettings = config.MutableTableServiceConfig()->MutableBatchOperationSettings();
        batchSettings->SetMaxBatchSize(2);
        batchSettings->SetPartitionExecutionLimit(1);
        auto [runtime, server, sender] = CreateServer(1, config);
        CreateShardedTable(server, sender, "/Root", "table-1", 2, false);
        auto* uploader = RegisterUploader(runtime);
        TStringBuilder fill;
        TStringBuilder updated;
        fill << "UPSERT INTO `/Root/table-1` (key, value) VALUES ";
        for (ui64 i = 0; i < 10; ++i) {
            const ui64 key = i < 5 ? i + 1 : 4000000000 + i - 5;
            fill << (i ? ", " : "") << "(" << key << "u, 0u)";
            updated << "key = " << key << ", value = 42\n";
        }
        fill << ";";
        for (const bool tracing : {false, true}) {
            for (const auto mode : {Ydb::Table::QueryStatsCollection::STATS_COLLECTION_NONE,
                    Ydb::Table::QueryStatsCollection::STATS_COLLECTION_BASIC}) {
                ExecSQL(runtime, sender, fill, 0);
                for (const bool erase : {false, true}) {
                    ClearUploader(*uploader);
                    std::set<TActorId> partitionedExecuters;
                    ui64 batches = 0;
                    ui64 cpuUs = 0;
                    ui64 waitUs = 0;
                    ui64 spilledBytes = 0;
                    ui64 changedRows = 0;
                    double maxSkew = 0;
                    bool incomplete = false;
                    std::optional<NYql::NDqProto::TDqExecutionStats> batchResult;
                    const auto responses = runtime.AddObserver<NKqp::TEvKqpExecuter::TEvTxResponse>(
                        [&](NKqp::TEvKqpExecuter::TEvTxResponse::TPtr& ev) {
                            const auto& response = ev->Get()->Record.GetResponse();
                            if (runtime.FindActorName(ev->GetRecipientRewrite()) == "KQP_PARTITIONED_EXECUTER"
                                    && response.GetStatus() == Ydb::StatusIds::SUCCESS) {
                                partitionedExecuters.insert(ev->GetRecipientRewrite());
                                ++batches;
                                const auto& stats = response.GetResult().GetStats();
                                NKqpProto::TKqpExecutionExtraStats extra;
                                stats.GetExtra().UnpackTo(&extra);
                                cpuUs += NKqp::GetExecutionTraceCpuTimeUs(stats);
                                waitUs += extra.GetWaitTimeUs();
                                spilledBytes += extra.GetSpilledBytes();
                                maxSkew = std::max(maxSkew, extra.GetMaxTaskSkew());
                                incomplete |= extra.GetTaskStatsIncomplete();
                                for (const auto& table : stats.GetTables()) {
                                    changedRows += table.GetWriteRows() + table.GetEraseRows();
                                }
                                if (!tracing) {
                                    UNIT_ASSERT(!extra.HasCpuTimeUs());
                                }
                            } else if (partitionedExecuters.contains(ev->Sender)) {
                                batchResult = response.GetResult().GetStats();
                            }
                        });
                    auto request = MakeSQLRequest(erase ? "BATCH DELETE FROM `/Root/table-1`;"
                        : "BATCH UPDATE `/Root/table-1` SET value = 42u;");
                    request->Record.MutableRequest()->SetType(NKikimrKqp::QUERY_TYPE_SQL_GENERIC_QUERY);
                    request->Record.MutableRequest()->ClearTxControl();
                    request->Record.MutableRequest()->SetCollectStats(mode);
                    ExecRequest(runtime, sender, std::move(request), tracing ? 15 : 0);
                    UNIT_ASSERT_VALUES_EQUAL(partitionedExecuters.size(), 1);
                    UNIT_ASSERT_C(batches >= 6, batches);
                    UNIT_ASSERT_VALUES_EQUAL(changedRows, 10);
                    UNIT_ASSERT(batchResult);
                    UNIT_ASSERT_VALUES_EQUAL(batchResult->HasExtra(), tracing);
                    ui64 exportedRows = 0;
                    for (const auto& table : batchResult->GetTables()) {
                        exportedRows += table.GetWriteRows() + table.GetEraseRows();
                    }
                    UNIT_ASSERT_VALUES_EQUAL(exportedRows, changedRows);
                    UNIT_ASSERT_VALUES_EQUAL(batchResult->GetCpuTimeUs(),
                        mode == Ydb::Table::QueryStatsCollection::STATS_COLLECTION_BASIC ? cpuUs : 0);
                    if (tracing) {
                        NKqpProto::TKqpExecutionExtraStats extra;
                        UNIT_ASSERT(batchResult->GetExtra().UnpackTo(&extra));
                        UNIT_ASSERT(cpuUs > 0);
                        UNIT_ASSERT_VALUES_EQUAL(extra.GetCpuTimeUs(), cpuUs);
                        UNIT_ASSERT_VALUES_EQUAL(extra.GetWaitTimeUs(), waitUs);
                        UNIT_ASSERT_VALUES_EQUAL(extra.GetSpilledBytes(), spilledBytes);
                        UNIT_ASSERT_VALUES_EQUAL(extra.GetMaxTaskSkew(), maxSkew);
                        UNIT_ASSERT_VALUES_EQUAL(extra.GetTaskStatsIncomplete(), incomplete);
                        const auto* query = FindSpan(*uploader, "Query session");
                        UNIT_ASSERT(query);
                        UNIT_ASSERT_VALUES_EQUAL(FindAttribute(*query, "ydb.rows_written")->value().int_value(), changedRows);
                        UNIT_ASSERT(FindAttribute(*query, "ydb.cpu_us")->value().int_value() >= static_cast<i64>(cpuUs));
                    } else {
                        UNIT_ASSERT(uploader->Spans.empty());
                    }
                    UNIT_ASSERT_VALUES_EQUAL(ReadShardedTable(runtime, "/Root/table-1"), erase ? TString() : TString(updated));
                }
            }
        }
    }

    Y_UNIT_TEST(ScriptQueryUsesWorkerStatistics) {
        NKqp::TKikimrSettings settings;
        settings.SetWithSampleTables(false);
        auto* sampling = settings.AppConfig.MutableTracingConfig()->AddSampling();
        sampling->SetFraction(1.0);
        sampling->SetLevel(15);
        sampling->SetMaxTracesPerMinute(1'000'000);
        sampling->SetMaxTracesBurst(1'000'000);
        NKqp::TKikimrRunner kikimr(settings);
        kikimr.GetTestClient().CreateTable("/Root", R"(
            Name: "table-1"
            Columns { Name: "key", Type: "Uint64" }
            Columns { Name: "value", Type: "Uint64" }
            KeyColumnNames: ["key"]
        )");
        auto session = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        const auto write = session.ExecuteDataQuery(
            "UPSERT INTO `/Root/table-1` (key, value) VALUES (1u, 10u), (2u, 20u);",
            NYdb::NTable::TTxControl::BeginTx().CommitTx()).GetValueSync();
        UNIT_ASSERT_C(write.IsSuccess(), write.GetIssues().ToString());
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        RegisterUploader(runtime);
        NYdb::NScripting::TScriptingClient client(kikimr.GetDriver());
        for (const bool streaming : {false, true}) {
            for (const auto mode : {NYdb::NTable::ECollectQueryStatsMode::None,
                    NYdb::NTable::ECollectQueryStatsMode::Basic}) {
                const auto requestSettings = NYdb::NScripting::TExecuteYqlRequestSettings()
                    .CollectQueryStats(mode).ReportCostInfo(true);
                const TString sql = TStringBuilder() << "SELECT SUM(value) FROM `/Root/table-1`; -- stats " << static_cast<int>(mode);
                float consumedRu = 0;
                bool hasStats = false;
                if (streaming) {
                    auto iterator = client.StreamExecuteYqlScript(sql, requestSettings).GetValueSync();
                    UNIT_ASSERT_C(iterator.IsSuccess(), iterator.GetIssues().ToString());
                    while (true) {
                        auto part = iterator.ReadNext().GetValueSync();
                        consumedRu += part.GetConsumedRu();
                        hasStats |= part.HasQueryStats();
                        if (!part.IsSuccess()) {
                            UNIT_ASSERT_C(part.EOS(), part.GetIssues().ToString());
                            break;
                        }
                    }
                } else {
                    const auto result = client.ExecuteYqlScript(sql, requestSettings).GetValueSync();
                    UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
                    consumedRu = result.GetConsumedRu();
                    hasStats = result.GetStats().has_value();
                }
                const auto type = streaming ? NKikimrKqp::QUERY_TYPE_SQL_SCRIPT_STREAMING : NKikimrKqp::QUERY_TYPE_SQL_SCRIPT;
                const auto snapshot = WaitForQueryTrace(runtime, sql, type, {"Query session", "Query Proxy", "Execute plan"});
                const auto query = std::ranges::find_if(snapshot.Spans, [&](const auto& span) {
                    const auto* queryType = FindAttribute(span, "ydb.query.type");
                    return span.name() == "Query session" && queryType
                        && queryType->value().string_value() == NKikimrKqp::EQueryType_Name(type);
                });
                UNIT_ASSERT_C(query != snapshot.Spans.end(), snapshot.PrintTraces());
                UNIT_ASSERT_VALUES_EQUAL(FindAttribute(*query, "ydb.rows_read")->value().int_value(), 2);
                UNIT_ASSERT(FindAttribute(*query, "ydb.bytes_read")->value().int_value() > 0);
                UNIT_ASSERT(FindAttribute(*query, "ydb.cpu_us")->value().int_value() > 0);
                UNIT_ASSERT_VALUES_EQUAL(FindAttribute(*query, "ydb.consumed_ru")->value().int_value(), consumedRu);
                UNIT_ASSERT_VALUES_EQUAL(hasStats, mode == NYdb::NTable::ECollectQueryStatsMode::Basic);
            }
        }
    }

    Y_UNIT_TEST(RecompileRefreshesRequestedTableDiagnostics) {
        auto [runtime, server, sender] = CreateServer();
        CreateShardedTable(server, sender, "/Root", "table-1", 1, false);
        const auto session = CreateSession(runtime, sender, NKikimrKqp::QUERY_TYPE_SQL_DML);
        auto request = MakeSQLRequest("SELECT * FROM `/Root/table-1`;");
        request->Record.MutableRequest()->SetSessionId(session);
        request->Record.MutableRequest()->SetCollectDiagnostics(true);
        request->Record.MutableRequest()->MutableQueryCachePolicy()->set_keep_in_cache(true);
        const auto prepared = ExecRequest(runtime, sender, std::move(request), 0);
        UNIT_ASSERT(prepared.GetResponse().GetPreparedQuery());
        UNIT_ASSERT(prepared.GetResponse().GetQueryDiagnostics().Contains("table_metadata"));
        UNIT_ASSERT(!prepared.GetResponse().GetQueryDiagnostics().Contains("AddedForRecompile"));

        ExecSQL(runtime, sender, "ALTER TABLE `/Root/table-1` ADD COLUMN AddedForRecompile Uint64;",
            0, Ydb::StatusIds::SUCCESS, {}, 0, NKikimrKqp::QUERY_TYPE_SQL_DDL);
        ui32 recompilations = 0;
        const auto observer = runtime.AddObserver<NKqp::TEvKqp::TEvRecompileRequest>(
            [&](NKqp::TEvKqp::TEvRecompileRequest::TPtr& ev) {
                ++recompilations;
                UNIT_ASSERT(ev->Get()->CollectDiagnostics);
            });
        request = MakeSQLRequest("");
        request->Record.MutableRequest()->SetSessionId(session);
        request->Record.MutableRequest()->SetAction(NKikimrKqp::QUERY_ACTION_EXECUTE_PREPARED);
        request->Record.MutableRequest()->SetType(NKikimrKqp::QUERY_TYPE_PREPARED_DML);
        request->Record.MutableRequest()->SetPreparedQuery(prepared.GetResponse().GetPreparedQuery());
        request->Record.MutableRequest()->SetCollectDiagnostics(true);
        const auto recompiled = ExecRequest(runtime, sender, std::move(request), 0);
        UNIT_ASSERT_VALUES_EQUAL(recompilations, 1);
        UNIT_ASSERT_C(recompiled.GetResponse().GetQueryDiagnostics().Contains("AddedForRecompile"),
            recompiled.GetResponse().GetQueryDiagnostics());
    }

    NKqp::TKikimrSettings ExternalTracingSettings() {
        NKqp::TKikimrSettings settings;
        settings.SetWithSampleTables(false);
        auto* tracing = settings.AppConfig.MutableTracingConfig()->AddExternalThrottling();
        tracing->SetLevel(15);
        tracing->SetMaxTracesPerMinute(1'000'000);
        tracing->SetMaxTracesBurst(1'000'000);
        return settings;
    }

    TTraceSnapshot WaitForExternalTrace(TTestActorRuntime& runtime, TStringBuf traceparent,
            std::initializer_list<TStringBuf> requiredSpans) {
        const auto parent = NWilson::TTraceId::FromTraceparentHeader(traceparent);
        const TString traceId(static_cast<const char*>(parent.GetTraceIdPtr()), parent.GetTraceIdSize());
        const auto deadline = TInstant::Now() + TDuration::Seconds(30);
        TTraceSnapshot snapshot;
        do {
            auto promise = NThreading::NewPromise<std::vector<TTraceSnapshot::TOtelSpan>>();
            runtime.GetActorSystem(0)->Send(MakeWilsonUploaderId(), NActors::NewEvent<TFakeWilsonUploader::TEvGetSnapshot>(promise));
            UNIT_ASSERT_C(promise.GetFuture().Wait(deadline - TInstant::Now()), "Uploader did not return a snapshot");
            snapshot = {};
            TTraceSnapshot::TOtelSpan clientSpan;
            clientSpan.set_name("Client request");
            clientSpan.set_trace_id(traceId);
            clientSpan.set_span_id(parent.GetSpanIdPtr(), parent.GetSpanIdSize());
            snapshot.AddSpan(clientSpan);
            for (const auto& span : promise.GetFuture().GetValueSync()) {
                if (span.trace_id() == traceId) {
                    snapshot.AddSpan(span);
                }
            }
            if (std::ranges::all_of(requiredSpans, [&](TStringBuf name) { return FindSpan(snapshot, name); })
                    && snapshot.BuildTraceTrees()) {
                AssertDescendant(snapshot, "GrpcRequestProxy", "Client request");
                return snapshot;
            }
            Sleep(TDuration::MilliSeconds(10));
        } while (TInstant::Now() < deadline);
        UNIT_FAIL("External trace did not complete: " << traceparent << "; " << snapshot.PrintTraces());
        return {};
    }

    Y_UNIT_TEST_TWIN(TransactionTracePropagation, TableService) {
        NKqp::TKikimrRunner kikimr(ExternalTracingSettings());
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        RegisterUploader(runtime);
        const TString beginParent = "00-11111111111111111111111111111111-1111111111111111-01";
        const TString commitParent = "00-22222222222222222222222222222222-2222222222222222-01";
        const TString rollbackParent = "00-33333333333333333333333333333333-3333333333333333-01";

        auto check = [&](auto beginTransaction, auto commitSettings, auto rollbackSettings) {
            auto begin = beginTransaction(beginParent);
            UNIT_ASSERT_C(begin.IsSuccess(), begin.GetIssues().ToString());
            auto snapshot = WaitForExternalTrace(runtime, beginParent, {"GrpcRequestProxy", "Query Proxy", "Begin transaction"});
            AssertDescendant(snapshot, "Begin transaction", "GrpcRequestProxy");

            auto tx = begin.GetTransaction();
            auto commit = tx.Commit(commitSettings.TraceParent(commitParent)).GetValueSync();
            UNIT_ASSERT_C(commit.IsSuccess(), commit.GetIssues().ToString());
            snapshot = WaitForExternalTrace(runtime, commitParent, {"GrpcRequestProxy", "Query Proxy", "Commit transaction"});
            AssertDescendant(snapshot, "Commit transaction", "GrpcRequestProxy");

            begin = beginTransaction(TString());
            UNIT_ASSERT_C(begin.IsSuccess(), begin.GetIssues().ToString());
            tx = begin.GetTransaction();
            auto rollback = tx.Rollback(rollbackSettings.TraceParent(rollbackParent)).GetValueSync();
            UNIT_ASSERT_C(rollback.IsSuccess(), rollback.GetIssues().ToString());
            snapshot = WaitForExternalTrace(runtime, rollbackParent, {"GrpcRequestProxy", "Query Proxy", "Rollback transaction"});
            AssertDescendant(snapshot, "Rollback transaction", "GrpcRequestProxy");
        };
        if constexpr (TableService) {
            auto sessionResult = kikimr.GetTableClient().CreateSession().GetValueSync();
            UNIT_ASSERT_C(sessionResult.IsSuccess(), sessionResult.GetIssues().ToString());
            auto session = sessionResult.GetSession();
            check([&](const TString& parent) {
                return session.BeginTransaction(NYdb::NTable::TTxSettings::SerializableRW(),
                    NYdb::NTable::TBeginTxSettings().TraceParent(parent)).GetValueSync();
            }, NYdb::NTable::TCommitTxSettings(), NYdb::NTable::TRollbackTxSettings());
        } else {
            auto sessionResult = kikimr.GetQueryClient().GetSession().GetValueSync();
            UNIT_ASSERT_C(sessionResult.IsSuccess(), sessionResult.GetIssues().ToString());
            auto session = sessionResult.GetSession();
            check([&](const TString& parent) {
                return session.BeginTransaction(NYdb::NQuery::TTxSettings::SerializableRW(),
                    NYdb::NQuery::TBeginTxSettings().TraceParent(parent)).GetValueSync();
            }, NYdb::NQuery::TCommitTxSettings(), NYdb::NQuery::TRollbackTxSettings());
        }
    }

    Y_UNIT_TEST(SdkRequestVariantsTracePropagation) {
        auto settings = ExternalTracingSettings();
        settings.AppConfig.MutableTableServiceConfig()->SetEnableReadCommittedIsolation(true);
        settings.SetEnableStrictSerializableIsolation(true);
        NKqp::TKikimrRunner kikimr(settings);
        kikimr.GetTestClient().CreateTable("/Root", R"(
            Name: "trace_variants"
            Columns { Name: "key", Type: "Uint64" }
            KeyColumnNames: ["key"]
        )");
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        RegisterUploader(runtime);
        auto tableSession = kikimr.GetTableClient().CreateSession().GetValueSync().GetSession();
        auto queryClient = kikimr.GetQueryClient();
        const TString sql = "SELECT * FROM `/Root/trace_variants`;";
        auto newParent = [] {
            auto parent = NWilson::TTraceId::NewTraceId(15, 4095).Span(15).ToTraceresponseHeader();
            parent.back() = '1';
            return parent;
        };
        auto check = [&](const auto& result, const TString& parent, TStringBuf spanName,
                NYdb::EStatus expected = NYdb::EStatus::SUCCESS) {
            UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), expected, result.GetIssues().ToString());
            const auto snapshot = WaitForExternalTrace(runtime, parent, {"Query Proxy", spanName});
            AssertDescendant(snapshot, spanName, "Query Proxy");
            AssertStatus(snapshot, spanName, expected == NYdb::EStatus::SUCCESS
                ? NTraceProto::Status::STATUS_CODE_OK : NTraceProto::Status::STATUS_CODE_ERROR);
        };

        for (const auto& tx : {NYdb::NTable::TTxSettings::SerializableRW(), NYdb::NTable::TTxSettings::OnlineRO(),
                NYdb::NTable::TTxSettings::StaleRO(), NYdb::NTable::TTxSettings::SnapshotRO(),
                NYdb::NTable::TTxSettings::SnapshotRW(), NYdb::NTable::TTxSettings::StrictSerializableRW()}) {
            const auto parent = newParent();
            check(tableSession.ExecuteDataQuery(sql, NYdb::NTable::TTxControl::BeginTx(tx).CommitTx(),
                NYdb::NTable::TExecDataQuerySettings().TraceParent(parent)).GetValueSync(), parent, "Query session");
        }
        for (const auto& tx : {NYdb::NQuery::TTxSettings::SerializableRW(), NYdb::NQuery::TTxSettings::OnlineRO(),
                NYdb::NQuery::TTxSettings::StaleRO(), NYdb::NQuery::TTxSettings::SnapshotRO(),
                NYdb::NQuery::TTxSettings::SnapshotRW(), NYdb::NQuery::TTxSettings::ReadCommittedRW(),
                NYdb::NQuery::TTxSettings::StrictSerializableRW()}) {
            const auto parent = newParent();
            check(queryClient.ExecuteQuery(sql, NYdb::NQuery::TTxControl::BeginTx(tx).CommitTx(),
                NYdb::NQuery::TExecuteQuerySettings().TraceParent(parent)).GetValueSync(), parent, "Query session");
        }

        auto parent = newParent();
        auto prepared = tableSession.PrepareDataQuery(sql,
            NYdb::NTable::TPrepareDataQuerySettings().TraceParent(parent)).GetValueSync();
        check(prepared, parent, "Prepare query");
        parent = newParent();
        check(prepared.GetQuery().Execute(NYdb::NTable::TTxControl::BeginTx().CommitTx(),
            NYdb::NTable::TExecDataQuerySettings().TraceParent(parent)).GetValueSync(), parent, "Query session");

        for (const auto mode : {NYdb::NQuery::EExecMode::Validate, NYdb::NQuery::EExecMode::Explain}) {
            parent = newParent();
            const auto result = queryClient.ExecuteQuery(sql, NYdb::NQuery::TTxControl::NoTx(),
                NYdb::NQuery::TExecuteQuerySettings().ExecMode(mode).TraceParent(parent)).GetValueSync();
            const bool validate = mode == NYdb::NQuery::EExecMode::Validate;
            if (validate) {
                UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "Unexpected query type");
            }
            check(result, parent, validate ? "Validate query" : "Explain query",
                validate ? NYdb::EStatus::BAD_REQUEST : NYdb::EStatus::SUCCESS);
        }
        NYdb::NScripting::TScriptingClient scripting(kikimr.GetDriver());
        for (const auto mode : {NYdb::NScripting::ExplainYqlRequestMode::Validate, NYdb::NScripting::ExplainYqlRequestMode::Plan}) {
            parent = newParent();
            check(scripting.ExplainYqlScript(sql,
                NYdb::NScripting::TExplainYqlRequestSettings().Mode(mode).TraceParent(parent)).GetValueSync(),
                parent, mode == NYdb::NScripting::ExplainYqlRequestMode::Validate ? "Validate query" : "Explain query");
        }

        parent = newParent();
        check(queryClient.ExecuteQuery("SELECT 42;", NYdb::NQuery::TTxControl::NoTx(),
            NYdb::NQuery::TExecuteQuerySettings().Syntax(NYdb::NQuery::ESyntax::Pg).TraceParent(parent)).GetValueSync(),
            parent, "Query session", NYdb::EStatus::BAD_REQUEST);
    }

    Y_UNIT_TEST(ExecuteScriptTracePropagation) {
        NKqp::TKikimrRunner kikimr(ExternalTracingSettings());
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        RegisterUploader(runtime);
        auto client = kikimr.GetQueryClient();
        const TString traceparent = "00-44444444444444444444444444444444-4444444444444444-01";
        auto operation = client.ExecuteScript("SELECT 42;",
            NYdb::NQuery::TExecuteScriptSettings().TraceParent(traceparent)).GetValueSync();
        UNIT_ASSERT_C(operation.Status().IsSuccess(), operation.Status().GetIssues().ToString());
        auto snapshot = WaitForExternalTrace(runtime, traceparent,
            {"GrpcRequestProxy", "Query Proxy", "Query session", "Compile query", "Execute plan"});
        AssertDescendant(snapshot, "Query session", "GrpcRequestProxy");
        AssertDescendant(snapshot, "Compile query", "Query session");
        AssertDescendant(snapshot, "Execute plan", "Query session");

    }

    Y_UNIT_TEST(CompileTimeLiteralTracePropagation) {
        auto settings = ExternalTracingSettings();
        // Compile-time Execute plan spans belong to the legacy literal executer.
        settings.AppConfig.MutableTableServiceConfig()->SetEnableNewRBO(false);
        NKqp::TKikimrRunner kikimr(settings);
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        RegisterUploader(runtime);
        auto client = kikimr.GetTableClient();
        auto session = client.CreateSession().GetValueSync().GetSession();
        const TString traceparent = "00-55555555555555555555555555555555-5555555555555555-01";
        auto result = session.ExplainDataQuery("SELECT 42;",
            NYdb::NTable::TExplainDataQuerySettings().TraceParent(traceparent)).GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        auto snapshot = WaitForExternalTrace(runtime, traceparent,
            {"GrpcRequestProxy", "Explain query", "Compile query", "Execute plan"});
        AssertDescendant(snapshot, "Compile query", "GrpcRequestProxy");
        AssertDescendant(snapshot, "Execute plan", "Compile query");
    }

    Y_UNIT_TEST(NewRboTableFreeExplainTracePropagation) {
        auto settings = ExternalTracingSettings();
        settings.AppConfig.MutableTableServiceConfig()->SetEnableNewRBO(true);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableFallbackToYqlOptimizer(false);
        NKqp::TKikimrRunner kikimr(settings);
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        RegisterUploader(runtime);
        auto client = kikimr.GetTableClient();
        auto session = client.CreateSession().GetValueSync().GetSession();
        const TString traceparent = "00-55555555555555555555555555555555-5555555555555555-01";
        auto result = session.ExplainDataQuery("SELECT 42;",
            NYdb::NTable::TExplainDataQuerySettings().TraceParent(traceparent)).GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        auto snapshot = WaitForExternalTrace(runtime, traceparent,
            {"GrpcRequestProxy", "Explain query", "Compile query"});
        AssertDescendant(snapshot, "Compile query", "GrpcRequestProxy");
        // NewRBO leaves this expression for runtime, so explaining it does not execute a plan.
        UNIT_ASSERT_C(!FindSpan(snapshot, "Execute plan"), snapshot.PrintTraces());
    }

    Y_UNIT_TEST(ParseFailureTrace) {
        NKikimrConfig::TAppConfig config;
        config.MutableTableServiceConfig()->SetEnableNewRBO(true);
        config.MutableTableServiceConfig()->SetEnableFallbackToYqlOptimizer(false);
        auto [runtime, server, sender] = CreateServer(1, config);
        auto* uploader = RegisterUploader(runtime);
        ExecSQL(runtime, sender, "SELECT FROM;", 15, Ydb::StatusIds::GENERIC_ERROR);
        AssertStatus(*uploader, "Parse query", NTraceProto::Status::STATUS_CODE_ERROR);
        AssertStatus(*uploader, "Compile query", NTraceProto::Status::STATUS_CODE_ERROR);
    }

    NKqp::TKikimrSettings NewRboTracingSettings() {
        auto settings = ExternalTracingSettings();
        settings.AppConfig.MutableTableServiceConfig()->SetEnableNewRBO(true);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableFallbackToYqlOptimizer(false);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableFallbackOnMultipleStatements(true);
        settings.AppConfig.MutableTableServiceConfig()->SetAllowOlapDataQuery(true);
        return settings;
    }

    void CreateJoinTables(NYdb::NQuery::TQueryClient& client) {
        for (const TString table : {"Customers", "Orders"}) {
            auto result = client.ExecuteQuery(TStringBuilder()
                << "CREATE TABLE `/Root/" << table << "` (Id Int64 NOT NULL, Ref Int64, Value Int64, PRIMARY KEY (Id)) "
                << "WITH (STORE = COLUMN);", NYdb::NQuery::TTxControl::NoTx()).GetValueSync();
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        }
    }

    TTraceSnapshot ExplainJoinQuery(TTestActorRuntime& runtime, NYdb::NQuery::TQueryClient& client, const TString& traceparent) {
        auto result = client.ExecuteQuery(R"(
            SELECT c.Id, SUM(o.Value) AS Total
            FROM `/Root/Customers` AS c JOIN `/Root/Orders` AS o ON c.Id = o.Ref
            WHERE o.Value > 10
            GROUP BY c.Id;
        )", NYdb::NQuery::TTxControl::NoTx(), NYdb::NQuery::TExecuteQuerySettings()
            .ExecMode(NYdb::NQuery::EExecMode::Explain).TraceParent(traceparent)).GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        return WaitForExternalTrace(runtime, traceparent, {"Get query plan", "Compile query", "Build explain plan"});
    }

    void AssertOptimizer(const TTraceSnapshot& snapshot, TStringBuf optimizer) {
        const auto* optimize = FindSpan(snapshot, "Optimize query");
        UNIT_ASSERT_C(optimize, snapshot.PrintTraces());
        const auto* attribute = FindAttribute(*optimize, NKqp::OptimizerAttribute);
        UNIT_ASSERT_C(attribute, optimize->DebugString());
        UNIT_ASSERT_VALUES_EQUAL(attribute->value().string_value(), optimizer);
    }

    void AssertLink(const TTraceSnapshot::TOtelSpan& span, const TTraceSnapshot::TOtelSpan& dependency,
            TStringBuf relation = NKqp::DependsOnRelation) {
        UNIT_ASSERT_C(std::ranges::any_of(span.links(), [&](const auto& link) {
            const auto* attribute = FindAttribute(link, NKqp::RelationAttribute);
            return link.span_id() == dependency.span_id() && link.trace_id() == dependency.trace_id()
                && attribute && attribute->value().string_value() == relation;
        }), span.DebugString());
    }

    void AssertSpawn(const TTraceSnapshot::TOtelSpan& span) {
        const auto* relation = FindAttribute(span, NKqp::ParentRelationAttribute);
        UNIT_ASSERT_C(relation && relation->value().string_value() == NKqp::SpawnRelation, span.DebugString());
    }

    Y_UNIT_TEST(NewRboCompilationTrace) {
        NKqp::TKikimrRunner kikimr(NewRboTracingSettings());
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        RegisterUploader(runtime);
        auto client = kikimr.GetQueryClient();
        CreateJoinTables(client);
        const TString traceparent = "00-66666666666666666666666666666666-6666666666666666-01";
        const auto snapshot = ExplainJoinQuery(runtime, client, traceparent);
        AssertOptimizer(snapshot, NKqp::NewRboOptimizer);
        AssertStatus(snapshot, "Compile query", NTraceProto::Status::STATUS_CODE_OK);
        for (const TStringBuf phase : {"Parse query", "Prepare logical query", "Prepare physical query"}) {
            AssertDescendant(snapshot, phase, "Compile query");
        }
        for (const TStringBuf step : {"Convert to new RBO operators", "Rule-based optimization", "Convert to physical plan"}) {
            AssertDescendant(snapshot, step, "Run new RBO");
        }
        AssertDescendant(snapshot, "Search join order", "Rule: Optimize CBO tree");
        AssertDescendant(snapshot, "Compile OLAP program", "Compile physical query");
        const auto* rule = FindSpanByPrefix(snapshot, "Rule: ");
        UNIT_ASSERT_C(rule, snapshot.PrintTraces());
        const auto* stage = FindParent(snapshot, *rule);
        UNIT_ASSERT_C(stage && stage->name().StartsWith("RBO stage: "), snapshot.PrintTraces());

        const auto& compile = *FindSpan(snapshot, "Compile query");
        AssertDescendant(snapshot, "Compile query", "Get query plan");
        AssertSpawn(compile);
        AssertLink(*FindSpan(snapshot, "Await compilation"), compile);
        AssertDescendant(snapshot, "Await table metadata", "Annotate IO");
        const auto& wait = *FindSpan(snapshot, "Await table metadata");
        UNIT_ASSERT(!FindAttribute(wait, NKqp::ParentRelationAttribute));
        size_t tables = 0;
        for (const auto& span : snapshot.Spans) {
            if (span.name() == "Resolve table metadata") {
                ++tables;
                AssertSpawn(span);
                AssertLink(wait, span);
                UNIT_ASSERT_VALUES_EQUAL(span.parent_span_id(), wait.parent_span_id());
            }
        }
        UNIT_ASSERT_VALUES_EQUAL(tables, 2);
        AssertDescendant(snapshot, "Load metadata", "Resolve table metadata");
        UNIT_ASSERT(!FindAttribute(*FindSpan(snapshot, "Load metadata"), NKqp::ParentRelationAttribute));
        const auto released = WaitForExternalTrace(runtime, traceparent, {"Release compilation state"});
        const auto& release = *FindSpan(released, "Release compilation state");
        AssertDescendant(released, "Release compilation state", "Compile query");
        AssertSpawn(release);
        AssertLink(release, compile, NKqp::FollowsFromRelation);

        // The multi-statement policy enables a legacy retry; the failed conversion stays in the trace.
        const TString fallbackTrace = "00-77777777777777777777777777777777-7777777777777777-01";
        auto result = client.ExecuteQuery("SELECT Id FROM `/Root/Customers`; SELECT Id FROM `/Root/Orders`;",
            NYdb::NQuery::TTxControl::NoTx(), NYdb::NQuery::TExecuteQuerySettings()
                .ExecMode(NYdb::NQuery::EExecMode::Explain).TraceParent(fallbackTrace)).GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        UNIT_ASSERT_STRING_CONTAINS(result.GetIssues().ToString(), "Fallback due to multiple statements flag");
        const auto fallback = WaitForExternalTrace(runtime, fallbackTrace, {"Compile query", "Convert to new RBO operators"});
        AssertStatus(fallback, "Convert to new RBO operators", NTraceProto::Status::STATUS_CODE_ERROR);
        AssertStatus(fallback, "Compile query", NTraceProto::Status::STATUS_CODE_OK);
    }

    Y_UNIT_TEST(IndexMetadataDependencies) {
        auto settings = NewRboTracingSettings();
        // Index metadata dependencies must be traced through the NewRBO compilation path.
        settings.AppConfig.MutableTableServiceConfig()->SetEnableFallbackOnRowTables(false);
        NKqp::TKikimrRunner kikimr(settings);
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        RegisterUploader(runtime);
        auto client = kikimr.GetQueryClient();
        auto created = client.ExecuteQuery(R"(
            CREATE TABLE `/Root/Indexed` (
                Id Int64 NOT NULL, Ref Int64, Value Int64,
                PRIMARY KEY (Id), INDEX ByRef GLOBAL ON (Ref), INDEX ByValue GLOBAL ON (Value)
            );
        )", NYdb::NQuery::TTxControl::NoTx()).GetValueSync();
        UNIT_ASSERT_C(created.IsSuccess(), created.GetIssues().ToString());
        const TString traceparent = "00-12121212121212121212121212121212-1212121212121212-01";
        auto explained = client.ExecuteQuery("SELECT Id FROM `/Root/Indexed` WHERE Ref = 1;",
            NYdb::NQuery::TTxControl::NoTx(), NYdb::NQuery::TExecuteQuerySettings()
                .ExecMode(NYdb::NQuery::EExecMode::Explain).TraceParent(traceparent)).GetValueSync();
        UNIT_ASSERT_C(explained.IsSuccess(), explained.GetIssues().ToString());
        const auto snapshot = WaitForExternalTrace(runtime, traceparent, {"Compile query", "Await index metadata"});
        const auto* wait = FindSpan(snapshot, "Await index metadata");
        UNIT_ASSERT(wait && wait->links_size() >= 2);
        UNIT_ASSERT(!FindAttribute(*wait, NKqp::ParentRelationAttribute));
        for (const auto& link : wait->links()) {
            UNIT_ASSERT_VALUES_EQUAL(FindAttribute(link, NKqp::RelationAttribute)->value().string_value(), NKqp::DependsOnRelation);
            const auto it = std::ranges::find_if(snapshot.Spans, [&](const auto& span) { return span.span_id() == link.span_id(); });
            UNIT_ASSERT(it != snapshot.Spans.end());
            UNIT_ASSERT_VALUES_EQUAL(it->name(), "Resolve index metadata");
            UNIT_ASSERT_VALUES_EQUAL(it->parent_span_id(), wait->parent_span_id());
            UNIT_ASSERT_VALUES_EQUAL(FindAttribute(*it, NKqp::ParentRelationAttribute)->value().string_value(), NKqp::SpawnRelation);
        }
    }

    Y_UNIT_TEST_QUAD(GenericPlanHitSkipsStageProgramBuild, NewRbo, CompileCacheV2) {
        auto settings = ExternalTracingSettings();
        settings.SetUseRealThreads(false);
        auto* config = settings.AppConfig.MutableTableServiceConfig();
        config->SetEnableNewRBO(true);
        config->SetEnableFallbackToYqlOptimizer(true);
        config->SetEnableFallbackOnRowTables(!NewRbo);
        config->SetCompileMaxActiveRequests(2);
        settings.FeatureFlags.SetEnableCompileCacheV2(CompileCacheV2);
        settings.FeatureFlags.SetEnableFdwTempTableCache(true);
        NKqp::TKikimrRunner kikimr(settings);
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        RegisterUploader(runtime);
        auto client = kikimr.GetQueryClient();
        const auto dir = runtime.WaitFuture(kikimr.GetSchemeClient().MakeDirectory("/Root/_temp"));
        UNIT_ASSERT_C(dir.IsSuccess(), dir.GetIssues().ToString());
        const auto tx = NYdb::NQuery::TTxControl::BeginTx().CommitTx();
        auto path = [](ui32 table) -> TString { return TStringBuilder() << "`/Root/_temp/tmp_" << table << "`"; };
        for (ui32 table : {17, 93, 42}) {
            const auto create = runtime.WaitFuture(client.ExecuteQuery("CREATE TABLE " + path(table) + " (id Uint32 NOT NULL, PRIMARY KEY (id))",
                NYdb::NQuery::TTxControl::NoTx()));
            UNIT_ASSERT_C(create.IsSuccess(), create.GetIssues().ToString());
            const auto write = runtime.WaitFuture(client.ExecuteQuery(TStringBuilder() << "UPSERT INTO " << path(table) << " (id) VALUES (" << table << "u)", tx));
            UNIT_ASSERT_C(write.IsSuccess(), write.GetIssues().ToString());
        }
        const TString firstTrace = "00-17171717171717171717171717171717-1717171717171717-01";
        const TString secondTrace = "00-93939393939393939393939393939393-9393939393939393-01";
        auto read = [&](ui32 table, const TString& traceparent) {
            // Both requests bind `__ydb_bind/0` to their own table and share the text after the pragma.
            const TString sql = TStringBuilder() << NKqp::BindTables({TStringBuilder() << "/Root/_temp/tmp_" << table})
                << "SELECT id FROM " << NKqp::BoundTable(0);
            return client.ExecuteQuery(sql, tx, NYdb::NQuery::TExecuteQuerySettings()
                .TraceParent(traceparent).StatsMode(NYdb::NQuery::EStatsMode::Basic));
        };

        // Hold the first plan before publication until the second request has looked it up.
        NActors::TBlockEvents<NKqp::TEvKqp::TEvCompileResponse> blocked(runtime, [](const auto& ev) {
            return bool(ev->Get()->CapturedGenericPlan);
        });
        auto first = read(17, firstTrace);
        runtime.WaitFor("captured generic plan", [&] { return !blocked.empty(); }, TDuration::Seconds(30));
        const auto secondParent = NWilson::TTraceId::FromTraceparentHeader(secondTrace);
        const TString secondId(static_cast<const char*>(secondParent.GetTraceIdPtr()), secondParent.GetTraceIdSize());
        bool lookedUp = false;
        const auto observer = runtime.AddObserver<NWilson::TEvWilson>([&](auto& ev) {
            const auto& span = ev->Get()->Span;
            lookedUp |= span.trace_id() == secondId && span.name() == "Lookup generic plan";
        });
        THashSet<TActorId> cacheRecipients;
        const auto responses = runtime.AddObserver<NKqp::TEvKqp::TEvCompileResponse>([&](auto& ev) {
            if (ev->Get()->Stats.GenericPlanHit) {
                UNIT_ASSERT(!ev->Get()->Stats.FromCache);
                UNIT_ASSERT(!ev->Get()->CheckTableVersions);
                cacheRecipients.insert(ev->Recipient);
            }
        });
        const auto navigates = runtime.AddObserver<TEvTxProxySchemeCache::TEvNavigateKeySet>([&](auto& ev) {
            UNIT_ASSERT_C(!cacheRecipients.contains(ev->Sender), "Generic plan hit rechecked freshly loaded metadata");
        });
        auto second = read(93, secondTrace);
        runtime.WaitFor("concurrent generic plan lookup", [&] { return lookedUp; }, TDuration::Seconds(30));
        blocked.Stop().Unblock();

        auto check = [&](auto future, ui32 table, const TString& traceparent, bool reuse) {
            const auto result = runtime.WaitFuture(future);
            UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            UNIT_ASSERT(result.GetStats());
            const auto compilation = result.GetStats()->GetCompilation();
            UNIT_ASSERT(compilation);
            UNIT_ASSERT_VALUES_EQUAL(compilation->IsFromCache(), reuse);
            auto rows = result.GetResultSetParser(0);
            UNIT_ASSERT(rows.TryNextRow());
            UNIT_ASSERT_VALUES_EQUAL(rows.ColumnParser(0).GetUint32(), table);
            // A reused plan is bound without the optimizer and the explain builder.
            const auto trace = kikimr.RunCall([&] {
                return reuse ? WaitForExternalTrace(runtime, traceparent, {"Compile query"})
                             : WaitForExternalTrace(runtime, traceparent, {"Compile query", "Compile physical query", "Build explain plan"});
            });
            const auto* hit = FindAttribute(*FindSpan(trace, "Compile query"), "ydb.compile.generic_plan_hit");
            UNIT_ASSERT_VALUES_EQUAL_C(hit && hit->value().bool_value(), reuse, trace.PrintTraces());
            UNIT_ASSERT_VALUES_EQUAL_C(FindSpan(trace, "Compile physical query") != nullptr, !reuse, trace.PrintTraces());
            // Optimizer fallback must keep the original reservation for the waiting compiler.
            UNIT_ASSERT_VALUES_EQUAL_C(std::ranges::count_if(trace.Spans, [](const auto& span) {
                return span.name() == "Lookup generic plan";
            }), 1, trace.PrintTraces());
            if (!reuse) {
                UNIT_ASSERT_VALUES_EQUAL_C(std::ranges::count_if(trace.Spans, [](const auto& span) {
                    return span.name() == "Set up compilation";
                }), NewRbo ? 1 : 2, trace.PrintTraces());
            }
        };
        // The second request found the plan under construction and waited for it inside the compiler.
        check(first, 17, firstTrace, false);
        check(second, 93, secondTrace, true);
        UNIT_ASSERT(!cacheRecipients.empty());

        // A published plan is reused for the third table without the optimizer.
        const TString thirdTrace = "00-42424242424242424242424242424242-4242424242424242-01";
        check(read(42, thirdTrace), 42, thirdTrace, true);
    }

    Y_UNIT_TEST_TWIN(CompilerPhasesAtProductionLevel, NewRbo) {
        auto settings = NewRboTracingSettings();
        settings.AppConfig.MutableTableServiceConfig()->SetEnableNewRBO(NewRbo);
        settings.AppConfig.MutableTracingConfig()->MutableExternalThrottling(0)->SetLevel(
            TComponentTracingLevels::ProductionVerbose);
        NKqp::TKikimrRunner kikimr(settings);
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        RegisterUploader(runtime);
        auto client = kikimr.GetQueryClient();
        CreateJoinTables(client);
        const auto snapshot = ExplainJoinQuery(runtime, client, "00-55555555555555555555555555555555-5555555555555555-01");
        AssertOptimizer(snapshot, NewRbo ? NKqp::NewRboOptimizer : NKqp::OldRboOptimizer);
        for (const TStringBuf phase : {"Prepare logical query", "Prepare physical query"}) {
            AssertDescendant(snapshot, phase, "Compile query");
        }
        for (const TStringBuf phase : {"Compile physical query", "Build explain plan"}) {
            AssertDescendant(snapshot, phase, "Prepare physical query");
        }
        AssertDescendant(snapshot, "Search join order", NewRbo ? "Rule-based optimization" : "Optimize query");
        AssertDescendant(snapshot, "Await table metadata", "Prepare logical query");
        UNIT_ASSERT(FindSpan(snapshot, "Await table metadata")->links_size() > 0);
        for (const TStringBuf step : {"Annotate IO", "Build KQL query", "Run new RBO", "RBO stage: ", "Rule: ", "Peephole physical stages"}) {
            UNIT_ASSERT_C(!FindSpanByPrefix(snapshot, step), step << ": " << snapshot.PrintTraces());
        }
        if constexpr (NewRbo) {
            AssertDescendant(snapshot, "Await column statistics", "Optimize query");
            UNIT_ASSERT(FindSpan(snapshot, "Await column statistics")->links_size() > 0);
            for (const TStringBuf phase : {"Prepare logical query", "Optimize query"}) {
                UNIT_ASSERT_VALUES_EQUAL_C(std::ranges::count_if(snapshot.Spans, [&](const auto& span) {
                    return span.name() == phase;
                }), 1, snapshot.PrintTraces());
            }
        } else {
            AssertDescendant(snapshot, "Convert to physical plan", "Prepare physical query");
        }
    }

    Y_UNIT_TEST(CompilerFallbackKeepsBothAttempts) {
        auto settings = ExternalTracingSettings();
        settings.AppConfig.MutableTableServiceConfig()->SetEnableNewRBO(true);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableFallbackToYqlOptimizer(true);
        NKqp::TKikimrRunner kikimr(settings);
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        RegisterUploader(runtime);
        auto client = kikimr.GetQueryClient();
        auto created = client.ExecuteQuery(R"(
            CREATE TABLE `/Root/FallbackTable` (Id Int64 NOT NULL, PRIMARY KEY (Id));
        )", NYdb::NQuery::TTxControl::NoTx()).GetValueSync();
        UNIT_ASSERT_C(created.IsSuccess(), created.GetIssues().ToString());

        const TString traceparent = "00-88888888888888888888888888888888-8888888888888888-01";
        auto result = client.ExecuteQuery(R"(
            PRAGMA ydb.OptFallbackToLegacyOptimizer = 'true';
            SELECT Id FROM `/Root/FallbackTable`;
        )", NYdb::NQuery::TTxControl::NoTx(), NYdb::NQuery::TExecuteQuerySettings()
            .ExecMode(NYdb::NQuery::EExecMode::Explain).TraceParent(traceparent)).GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        auto snapshot = WaitForExternalTrace(runtime, traceparent, {"Get query plan", "Compile query"});
        AssertStatus(snapshot, "Compile query", NTraceProto::Status::STATUS_CODE_OK);
        // The failed new RBO attempt stays under the Compile query that the
        // YQL optimizer completes.
        AssertDescendant(snapshot, "Annotate IO", "Compile query");
        UNIT_ASSERT_VALUES_EQUAL_C(std::ranges::count_if(snapshot.Spans, [](const auto& span) {
            return span.name() == "Set up compilation";
        }), 2, snapshot.PrintTraces());
        UNIT_ASSERT_C(std::ranges::any_of(snapshot.Spans, [](const auto& span) {
            return span.status().code() == NTraceProto::Status::STATUS_CODE_ERROR;
        }), snapshot.PrintTraces());
        // The retry is optimized by the old RBO.
        UNIT_ASSERT_C(std::ranges::any_of(snapshot.Spans, [](const auto& span) {
            const auto* optimizer = FindAttribute(span, NKqp::OptimizerAttribute);
            return span.name() == "Optimize query" && optimizer && optimizer->value().string_value() == NKqp::OldRboOptimizer;
        }), snapshot.PrintTraces());
    }

    Y_UNIT_TEST_TWIN(SnapshotManagerTracePropagation, Mvcc) {
        auto [runtime, server, sender] = CreateServer();
        CreateShardedTable(server, sender, "/Root", "table-1", 1, false);
        for (bool traced : {false, true}) {
            auto traceId = traced ? NWilson::TTraceId::NewTraceId(15, 4095) : NWilson::TTraceId();
            const auto manager = runtime.Register(NKqp::CreateKqpSnapshotManager("/Root", TDuration::Seconds(30)));
            runtime.SimulateSleep(TDuration::MilliSeconds(1));
            bool forwarded = false;
            const auto checkTrace = [&](auto& ev) {
                if (ev->Sender == manager) {
                    UNIT_ASSERT_VALUES_EQUAL(bool(ev->TraceId), bool(traceId));
                    if (traceId) {
                        UNIT_ASSERT(TString(static_cast<const char*>(ev->TraceId.GetTraceIdPtr()), ev->TraceId.GetTraceIdSize())
                            == TString(static_cast<const char*>(traceId.GetTraceIdPtr()), traceId.GetTraceIdSize()));
                    }
                    forwarded = true;
                }
            };
            auto mvccObserver = runtime.AddObserver<NLongTxService::TEvLongTxService::TEvAcquireReadSnapshot>(checkTrace);
            bool refreshed = false;
            bool discarded = false;
            auto persistentObserver = runtime.AddObserver<TEvTxUserProxy::TEvProposeTransaction>(
                [&](TEvTxUserProxy::TEvProposeTransaction::TPtr& ev) {
                    if (ev->Sender != manager) {
                        return;
                    }
                    const auto& transaction = ev->Get()->Record.GetTransaction();
                    if (transaction.HasCreateVolatileSnapshot()) {
                        checkTrace(ev);
                    } else {
                        UNIT_ASSERT(!ev->TraceId);
                        refreshed |= transaction.HasRefreshVolatileSnapshot();
                        discarded |= transaction.HasDiscardVolatileSnapshot();
                    }
                });
            std::unique_ptr<NKqp::TEvKqpSnapshot::TEvCreateSnapshotRequest> request;
            if constexpr (Mvcc) {
                request = NActors::MakeEventUnique<NKqp::TEvKqpSnapshot::TEvCreateSnapshotRequest>(TVector<TTableId>{}, 0);
            } else {
                TVector<NKikimrTxUserProxy::TCreateVolatileSnapshotTx::TTable> tables(1);
                tables[0].SetTablePath("/Root/table-1");
                request = NActors::MakeEventUnique<NKqp::TEvKqpSnapshot::TEvCreateSnapshotRequest>(std::move(tables), 0);
            }
            runtime.Send(IEventHandle::Create(manager, sender, request.release(), 0, 0, nullptr, NWilson::TTraceId(traceId)), 0, true);
            const auto result = runtime.GrabEdgeEventRethrow<NKqp::TEvKqpSnapshot::TEvCreateSnapshotResponse>(sender);
            UNIT_ASSERT_VALUES_EQUAL(static_cast<int>(result->Get()->Status), static_cast<int>(NKikimrIssues::TStatusIds::SUCCESS));
            UNIT_ASSERT(forwarded);
            if constexpr (!Mvcc) {
                runtime.SimulateSleep(TDuration::Seconds(11));
                UNIT_ASSERT(refreshed);
                runtime.Send(IEventHandle::Create(manager, sender, NActors::NewEvent<NKqp::TEvKqpSnapshot::TEvDiscardSnapshot>()));
                runtime.SimulateSleep(TDuration::Seconds(1));
                UNIT_ASSERT(discarded);
            }
        }
    }

    Y_UNIT_TEST(CommonConfigSamplesSdkReadPaths) {
        NKqp::TKikimrSettings settings;
        settings.SetWithSampleTables(false);
        settings.FeatureFlags.SetEnableFulltextIndex(true);
        settings.AppConfig.MutableTableServiceConfig()->SetBackportMode(
            NKikimrConfig::TTableServiceConfig_EBackportMode_All);
        settings.AppConfig.MutableTableServiceConfig()->SetEnableIndexStreamWrite(true);
        auto* sampling = settings.AppConfig.MutableTracingConfig()->AddSampling();
        sampling->SetFraction(1.0);
        sampling->SetLevel(15);
        sampling->SetMaxTracesPerMinute(1'000'000);
        sampling->SetMaxTracesBurst(1'000'000);
        NKqp::TKikimrRunner kikimr(settings);
        kikimr.GetTestClient().CreateTable("/Root", R"(
            Name: "table-1"
            Columns { Name: "key", Type: "Uint64" }
            Columns { Name: "value", Type: "Uint64" }
            KeyColumnNames: ["key"]
        )");
        auto& runtime = *kikimr.GetTestServer().GetRuntime();
        RegisterUploader(runtime);
        TTraceSnapshot snapshot;
        auto tableClient = kikimr.GetTableClient();
        auto session = tableClient.CreateSession().GetValueSync().GetSession();
        auto result = session.ExecuteDataQuery("SELECT * FROM `/Root/table-1`;",
            NYdb::NTable::TTxControl::BeginTx().CommitTx()).GetValueSync();
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
        snapshot = WaitForQueryTrace(runtime, "SELECT * FROM `/Root/table-1`;", NKikimrKqp::QUERY_TYPE_SQL_DML,
            {"Query session", "Query Proxy", "Datashard.Read", "Read table"});
        AssertDescendant(snapshot, "Query session", "Query Proxy");
        AssertDescendant(snapshot, "Datashard.Read", "Read table");

        auto iterator = tableClient.StreamExecuteScanQuery("SELECT * FROM `/Root/table-1`;").GetValueSync();
        UNIT_ASSERT_C(iterator.IsSuccess(), iterator.GetIssues().ToString());
        while (true) {
            auto part = iterator.ReadNext().GetValueSync();
            if (!part.IsSuccess()) {
                UNIT_ASSERT_C(part.EOS(), part.GetIssues().ToString());
                break;
            }
        }
        snapshot = WaitForQueryTrace(runtime, "SELECT * FROM `/Root/table-1`;", NKikimrKqp::QUERY_TYPE_SQL_SCAN,
            {"Query session", "Task: ", "Execute plan"});
        AssertDescendant(snapshot, "Task: ", "Execute plan");
        AssertStatus(snapshot, "Query session", NTraceProto::Status::STATUS_CODE_OK);

        auto db = kikimr.GetQueryClient();
        auto queryResult = db.ExecuteQuery("SELECT * FROM `/Root/table-1`;",
            NYdb::NQuery::TTxControl::BeginTx().CommitTx()).GetValueSync();
        UNIT_ASSERT_C(queryResult.IsSuccess(), queryResult.GetIssues().ToString());
        snapshot = WaitForQueryTrace(runtime, "SELECT * FROM `/Root/table-1`;", NKikimrKqp::QUERY_TYPE_SQL_GENERIC_CONCURRENT_QUERY,
            {"Query session", "Query Proxy", "Datashard.Read", "Read table"});
        AssertDescendant(snapshot, "Query session", "Query Proxy");
        AssertDescendant(snapshot, "Datashard.Read", "Read table");

        queryResult = db.ExecuteQuery(R"(
            CREATE TABLE `/Root/Texts` (
                Key Uint64,
                Text String,
                PRIMARY KEY (Key),
                INDEX fulltext_idx GLOBAL USING fulltext_plain ON (Text)
                    WITH (tokenizer=standard, use_filter_lowercase=true)
            );
        )", NYdb::NQuery::TTxControl::NoTx()).GetValueSync();
        UNIT_ASSERT_C(queryResult.IsSuccess(), queryResult.GetIssues().ToString());
        queryResult = db.ExecuteQuery(R"(
            UPSERT INTO `/Root/Texts` (Key, Text) VALUES
                (1, "Cats love cats"), (2, "Dogs love foxes");
        )", NYdb::NQuery::TTxControl::NoTx()).GetValueSync();
        UNIT_ASSERT_C(queryResult.IsSuccess(), queryResult.GetIssues().ToString());
        const TString sql = R"(
            SELECT Key FROM `/Root/Texts` VIEW `fulltext_idx`
            WHERE FulltextMatch(Text, "cats");
        )";
        queryResult = db.ExecuteQuery(sql, NYdb::NQuery::TTxControl::NoTx()).GetValueSync();
        UNIT_ASSERT_C(queryResult.IsSuccess(), queryResult.GetIssues().ToString());
        snapshot = WaitForQueryTrace(runtime, sql, NKikimrKqp::QUERY_TYPE_SQL_GENERIC_CONCURRENT_QUERY,
            {"Query session", "Datashard.Read", "Full-text search"});
        AssertDescendant(snapshot, "Datashard.Read", "Full-text search");
    }

    Y_UNIT_TEST(GatewayAndMetadataResolveParentAtStart) {
        auto [runtime, server, sender] = CreateServer();
        CreateShardedTable(server, sender, "/Root", "table-1", 1, false);
        auto* uploader = RegisterUploader(runtime);
        for (bool useProvider : {false, true}) {
            const auto fixed = NWilson::TTraceId::NewTraceId(15, 4095).Span(15);
            NWilson::TTraceId current;
            size_t resolutions = 0;
            std::function<NWilson::TTraceId()> provider;
            if (useProvider) {
                provider = [&] {
                    ++resolutions;
                    return NWilson::TTraceId(current);
                };
            }
            auto config = MakeIntrusive<NYql::TKikimrConfiguration>();
            config->FeatureFlags.SetEnableStatistics(false);
            std::shared_ptr<NYql::IKikimrGateway::IKqpTableMetadataLoader> loader =
                std::make_shared<NKqp::TKqpTableMetadataLoader>("local", runtime.GetActorSystem(0), config,
                    false, nullptr, std::nullopt, NWilson::TTraceId(fixed), provider);
            auto gateway = NKqp::CreateKikimrIcGateway("local", NKikimrKqp::QUERY_TYPE_SQL_GENERIC_QUERY,
                "/Root", "/Root", std::move(loader), runtime.GetActorSystem(0), runtime.GetNodeId(),
                MakeIntrusive<NKqp::TKqpRequestCounters>(), {}, NWilson::TTraceId(fixed), std::move(provider));

            TVector<NWilson::TTraceId> requests;
            const auto observer = runtime.AddObserver<TEvTxUserProxy::TEvNavigate>(
                [&](TEvTxUserProxy::TEvNavigate::TPtr& ev) { requests.emplace_back(ev->TraceId); });
            for (ui32 phase = 0; phase < (useProvider ? 3u : 1u); ++phase) {
                ClearUploader(*uploader);
                requests.clear();
                resolutions = 0;
                // An empty provider result must suppress even a nonempty fixed ID.
                current = phase < 2 ? fixed.Span(15) : NWilson::TTraceId();
                const auto expected = NWilson::TTraceId(useProvider ? current : fixed);
                auto listing = gateway->ListPath("local", "/Root");
                auto metadata = gateway->LoadTableMetadata("local", "/Root/table-1", {});
                UNIT_ASSERT_VALUES_EQUAL(resolutions, useProvider ? 2u : 0u);

                // Neither dispatch nor completion may look up the next phase's parent.
                current = NWilson::TTraceId::NewTraceId(15, 4095).Span(15);
                runtime.WaitFor("Gateway results", [&] { return listing.IsReady() && metadata.IsReady(); });
                UNIT_ASSERT(listing.GetValue().Success());
                UNIT_ASSERT(metadata.GetValue().Success());
                runtime.SimulateSleep(TDuration::MilliSeconds(1));
                UNIT_ASSERT_VALUES_EQUAL(resolutions, useProvider ? 2u : 0u);
                UNIT_ASSERT_VALUES_EQUAL(requests.size(), 1u);
                UNIT_ASSERT(requests.front() == expected);
                const auto* load = FindSpan(*uploader, "Load metadata");
                if (expected) {
                    UNIT_ASSERT(load);
                    UNIT_ASSERT_VALUES_EQUAL(load->parent_span_id(),
                        TString(static_cast<const char*>(expected.GetSpanIdPtr()), expected.GetSpanIdSize()));
                    UNIT_ASSERT_VALUES_EQUAL(load->trace_id(),
                        TString(static_cast<const char*>(expected.GetTraceIdPtr()), expected.GetTraceIdSize()));
                } else {
                    UNIT_ASSERT(!load);
                }
            }
        }
    }

    Y_UNIT_TEST(MetadataRequestsKeepInitiatingParent) {
        auto [runtime, server, sender] = CreateServer();
        CreateShardedTable(server, sender, "/Root", "table-1", 1, false);
        auto* uploader = RegisterUploader(runtime);
        const auto statistics = runtime.AllocateEdgeActor();
        runtime.RegisterService(NStat::MakeStatServiceID(runtime.GetNodeId()), statistics);

        auto config = MakeIntrusive<NYql::TKikimrConfiguration>();
        config->FeatureFlags.SetEnableStatistics(true);
        NWilson::TSpan query(15, NWilson::TTraceId::NewTraceId(15, 4095), "Metadata query",
            NWilson::EFlags::NONE, runtime.GetActorSystem(0));
        auto trace = MakeIntrusive<NKqp::TCompileTrace>(query.GetTraceId(), runtime.GetActorSystem(0));
        auto origin = trace->StartSpan(14, "Metadata origin");
        size_t resolutions = 0;
        auto loader = std::make_shared<NKqp::TKqpTableMetadataLoader>("local", runtime.GetActorSystem(0), config,
            false, nullptr, std::nullopt, query.GetTraceId(), [trace, &resolutions] {
                ++resolutions;
                return trace->GetCurrentParent();
            });
        trace->Push(origin);
        auto future = loader->LoadTableMetadata("local", "/Root/table-1", {}, "/Root", {});
        trace->Pop(origin);
        trace->Finish(false);
        trace = MakeIntrusive<NKqp::TCompileTrace>(query.GetTraceId(), runtime.GetActorSystem(0));

        // The metadata response and its statistics continuation execute only
        // after another compiler phase has become current.
        auto unrelated = trace->StartSpan(14, "Unrelated phase");
        trace->Push(unrelated);
        auto request = runtime.GrabEdgeEventRethrow<NStat::TEvStatistics::TEvGetStatistics>(statistics);
        UNIT_ASSERT(!future.IsReady());
        auto response = NActors::MakeEventUnique<NStat::TEvStatistics::TEvGetStatisticsResult>();
        response->Success = false;
        runtime.Send(IEventHandle::Create(request->Sender, statistics, response.release()));
        runtime.WaitFor("Metadata result", [&] { return future.IsReady(); });
        UNIT_ASSERT(future.GetValue().Success()); // Optional statistics failure preserves metadata.
        UNIT_ASSERT(future.GetValue().Metadata && !future.GetValue().Metadata->StatsLoaded);
        UNIT_ASSERT_VALUES_EQUAL(resolutions, 1u);
        trace->Pop(unrelated);
        unrelated.EndOk();
        origin.EndOk();
        query.EndOk();
        runtime.SimulateSleep(TDuration::MilliSeconds(1));

        const auto* metadata = FindSpan(*uploader, "Load metadata");
        const auto* stats = FindSpan(*uploader, "Load statistics");
        const auto* initiating = FindSpan(*uploader, "Metadata origin");
        UNIT_ASSERT(metadata && stats && initiating);
        UNIT_ASSERT_VALUES_EQUAL(metadata->parent_span_id(), initiating->span_id());
        UNIT_ASSERT_VALUES_EQUAL(stats->parent_span_id(), initiating->span_id());
        AssertLink(*stats, *metadata, NKqp::FollowsFromRelation);
        AssertStatus(*uploader, "Load statistics", NTraceProto::Status::STATUS_CODE_ERROR);
    }

    Y_UNIT_TEST_TWIN(CompileFailureAndCacheHit, CompileCacheV2) {
        NKikimrConfig::TAppConfig config;
        config.MutableFeatureFlags()->SetEnableCompileCacheV2(CompileCacheV2);
        auto [runtime, server, sender] = CreateServer(1, config);
        auto* uploader = RegisterUploader(runtime);
        ExecSQL(runtime, sender, "SELECT * FROM `/Root/missing_table`;", 15, Ydb::StatusIds::SCHEME_ERROR);
        AssertStatus(*uploader, "Get query plan", NTraceProto::Status::STATUS_CODE_ERROR);
        AssertStatus(*uploader, "Compile query", NTraceProto::Status::STATUS_CODE_ERROR);
        AssertStatus(*uploader, "Load metadata", NTraceProto::Status::STATUS_CODE_ERROR);
        // Loading metadata of a missing table succeeds: the query fails later,
        // since it needs the table (unlike e.g. CREATE TABLE).
        AssertStatus(*uploader, "Await table metadata", NTraceProto::Status::STATUS_CODE_OK);
        ClearUploader(*uploader);
        const TString sql = "SELECT 12345;";
        ExecSQL(runtime, sender, sql, 15, Ydb::StatusIds::SUCCESS, {}, 0, NKikimrKqp::QUERY_TYPE_SQL_DML, true);
        ClearUploader(*uploader);
        ExecSQL(runtime, sender, sql, 15, Ydb::StatusIds::SUCCESS, {}, 0, NKikimrKqp::QUERY_TYPE_SQL_DML, true);
        const auto* query = FindSpan(*uploader, "Query session");
        UNIT_ASSERT(query);
        const auto* hit = FindAttribute(*query, "ydb.compile.cache_hit");
        UNIT_ASSERT(hit && hit->value().bool_value());
        UNIT_ASSERT(!FindSpan(*uploader, "Compile query"));
    }

    Y_UNIT_TEST(CachedSchemaAndExplainTracePropagation) {
        auto [runtime, server, sender] = CreateServer();
        CreateShardedTable(server, sender, "/Root", "table-1", 1, false);
        auto* uploader = RegisterUploader(runtime);
        const TString sql = "SELECT * FROM `/Root/table-1` WHERE key = 123u;";
        for (const auto type : {NKikimrKqp::QUERY_TYPE_SQL_DML, NKikimrKqp::QUERY_TYPE_SQL_GENERIC_QUERY}) {
            const auto session = CreateSession(runtime, sender, type);
            TActorId sessionActor;
            NWilson::TTraceId queryParent;
            size_t sessionNavigates = 0;
            const auto requests = runtime.AddObserver<NKqp::TEvKqp::TEvQueryRequest>(
                [&](NKqp::TEvKqp::TEvQueryRequest::TPtr& ev) {
                    if (ev->Get()->GetQuery() == sql && ev->Sender != sender) {
                        sessionActor = ev->Recipient;
                        queryParent = NWilson::TTraceId(ev->TraceId);
                    }
                });
            const auto navigates = runtime.AddObserver<TEvTxProxySchemeCache::TEvNavigateKeySet>(
                [&](TEvTxProxySchemeCache::TEvNavigateKeySet::TPtr& ev) {
                    if (ev->Sender == sessionActor) {
                        UNIT_ASSERT(ev->TraceId);
                        UNIT_ASSERT(ev->TraceId.IsSameTrace(queryParent));
                        ++sessionNavigates;
                    }
                });
            for (size_t attempt = 0; attempt < 2; ++attempt) {
                ClearUploader(*uploader);
                ExecSQL(runtime, sender, sql, 15, Ydb::StatusIds::SUCCESS, session, 0, type, true);
            }
            UNIT_ASSERT_C(sessionNavigates > 0, uploader->PrintTraces());
            UNIT_ASSERT(FindAttribute(*FindSpan(*uploader, "Query session"), "ydb.compile.cache_hit")->value().bool_value());

            ClearUploader(*uploader);
            auto request = MakeSQLRequest("SELECT * FROM `/Root/table-1`;");
            request->Record.MutableRequest()->SetType(type);
            request->Record.MutableRequest()->SetAction(NKikimrKqp::QUERY_ACTION_EXPLAIN);
            request->Record.MutableRequest()->ClearTxControl();
            ExecRequest(runtime, sender, std::move(request));
            AssertDescendant(*uploader, "Partitioning", "Explain query");
        }
    }

    Y_UNIT_TEST(SchemeExecutionTracePropagation) {
        auto [runtime, server, sender] = CreateServer();
        auto* uploader = RegisterUploader(runtime);
        size_t schemeRequests = 0;
        NWilson::TTraceId queryParent;
        const auto requests = runtime.AddObserver<NKqp::TEvKqp::TEvQueryRequest>(
            [&](NKqp::TEvKqp::TEvQueryRequest::TPtr& ev) {
                if (ev->Sender == sender) {
                    queryParent = NWilson::TTraceId(ev->TraceId);
                }
            });
        const auto proposals = runtime.AddObserver<TEvTxUserProxy::TEvProposeTransaction>(
            [&](TEvTxUserProxy::TEvProposeTransaction::TPtr& ev) {
                const auto& modify = ev->Get()->Record.GetTransaction().GetModifyScheme();
                if (modify.GetCreateTable().GetName().StartsWith("trace_table")) {
                    UNIT_ASSERT(ev->TraceId);
                    UNIT_ASSERT(ev->TraceId.IsSameTrace(queryParent));
                    ++schemeRequests;
                }
            });
        for (const auto type : {NKikimrKqp::QUERY_TYPE_SQL_DDL, NKikimrKqp::QUERY_TYPE_SQL_GENERIC_QUERY}) {
            const auto sql = TStringBuilder() << "CREATE TABLE `/Root/trace_table" << static_cast<int>(type)
                << "` (key Uint32, PRIMARY KEY(key));";
            auto request = MakeSQLRequest(sql);
            request->Record.MutableRequest()->SetType(type);
            request->Record.MutableRequest()->ClearTxControl();
            ExecRequest(runtime, sender, std::move(request));
        }
        UNIT_ASSERT_VALUES_EQUAL(schemeRequests, 2);

        ClearUploader(*uploader);
        auto request = MakeSQLRequest("CREATE TOPIC `/Root/trace_topic`;");
        request->Record.MutableRequest()->SetType(NKikimrKqp::QUERY_TYPE_SQL_DDL);
        request->Record.MutableRequest()->ClearTxControl();
        ExecRequest(runtime, sender, std::move(request));
        AssertDescendant(*uploader, "LocalRpc", "Query Proxy");
    }

    Y_UNIT_TEST(SharedCompilationKeepsWaiterCoverageAndLink) {
        for (const auto type : {NKikimrKqp::QUERY_TYPE_SQL_DML, NKikimrKqp::QUERY_TYPE_SQL_GENERIC_QUERY}) {
            for (const bool traceFirst : {false, true}) {
                auto [runtime, server, sender] = CreateServer();
                CreateShardedTable(server, sender, "/Root", "table-1", 1, false);
                auto* uploader = RegisterUploader(runtime);
                const auto waiter = runtime.AllocateEdgeActor();
                TAutoPtr<IEventHandle> metadata;
                size_t compileRequests = 0;
                size_t metadataRequests = 0;
                const auto observer = runtime.AddObserver<NKqp::TEvKqp::TEvCompileRequest>(
                    [&](NKqp::TEvKqp::TEvCompileRequest::TPtr&) { ++compileRequests; });
                auto previous = runtime.SetEventFilter([&](TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& ev) {
                    if (ev->GetTypeRewrite() == TEvTxProxySchemeCache::TEvNavigateKeySetResult::EventType) {
                        const auto& result = static_cast<TEvTxProxySchemeCache::TEvNavigateKeySetResult*>(ev->GetBase())->Request->ResultSet;
                        if (std::ranges::any_of(result, [](const auto& entry) {
                                return CanonizePath(entry.Path) == "/Root/table-1";
                            })) {
                            ++metadataRequests;
                            if (!metadata) {
                                metadata = ev.Release();
                                return true;
                            }
                        }
                    }
                    return false;
                });
                auto send = [&](TActorId replyTo, bool traced) {
                    auto request = MakeSQLRequest("SELECT * FROM `/Root/table-1` WHERE key = 123u;", true);
                    ActorIdToProto(replyTo, request->Record.MutableRequestActorId());
                    request->Record.MutableRequest()->SetType(type);
                    NWilson::TTraceId traceId;
                    if (traced) {
                        traceId = NWilson::TTraceId::NewTraceId(15, 4095);
                    }
                    runtime.Send(new IEventHandle(NKqp::MakeKqpProxyID(runtime.GetNodeId()), replyTo,
                        request.Release(), 0, 0, nullptr, std::move(traceId)));
                };
                send(sender, traceFirst);
                TDispatchOptions blocked;
                blocked.FinalEvents.emplace_back([&](IEventHandle&) { return bool(metadata); });
                runtime.DispatchEvents(blocked);
                const size_t beforeWaiter = compileRequests;
                send(waiter, true);
                TDispatchOptions joined;
                joined.FinalEvents.emplace_back([&](IEventHandle&) { return compileRequests > beforeWaiter; });
                runtime.DispatchEvents(joined);
                runtime.SimulateSleep(TDuration::MilliSeconds(1));
                runtime.SetEventFilter(std::move(previous));
                runtime.Send(metadata.Release());
                size_t responses = 0;
                while (responses < 2) {
                    TAutoPtr<IEventHandle> handle;
                    auto replies = runtime.GrabEdgeEventsRethrow<NKqp::TEvKqp::TEvQueryResponse,
                        NKqp::TEvKqpExecuter::TEvStreamData>(handle);
                    if (auto* response = std::get<NKqp::TEvKqp::TEvQueryResponse*>(replies)) {
                        UNIT_ASSERT_VALUES_EQUAL(response->Record.GetYdbStatus(), Ydb::StatusIds::SUCCESS);
                        ++responses;
                        continue;
                    }
                    const auto& data = std::get<NKqp::TEvKqpExecuter::TEvStreamData*>(replies)->Record;
                    auto ack = MakeHolder<NKqp::TEvKqpExecuter::TEvStreamDataAck>(data.GetSeqNo(), data.GetChannelId());
                    ack->Record.SetFreeSpace(1 << 20);
                    runtime.Send(new IEventHandle(handle->Sender, handle->Recipient, ack.Release()));
                }
                runtime.SimulateSleep(TDuration::Seconds(1));
                UNIT_ASSERT_VALUES_EQUAL(metadataRequests, 1u);
                UNIT_ASSERT(uploader->BuildTraceTrees());
                const TFakeWilsonUploader::TOtelSpan* shared = nullptr;
                const TFakeWilsonUploader::TOtelSpan* owner = nullptr;
                for (const auto& span : uploader->Spans) {
                    if (span.name() != "Get query plan") {
                        continue;
                    }
                    if (const auto* coverage = FindAttribute(span, "ydb.trace.coverage")) {
                        UNIT_ASSERT_VALUES_EQUAL(coverage->value().string_value(), "joined_in_progress");
                        shared = &span;
                    } else {
                        owner = &span;
                    }
                }
                UNIT_ASSERT(shared);
                UNIT_ASSERT_VALUES_EQUAL(shared->links_size(), traceFirst ? 1 : 0);
                if (traceFirst) {
                    UNIT_ASSERT(owner);
                    UNIT_ASSERT_VALUES_EQUAL(shared->links(0).trace_id(), owner->trace_id());
                    UNIT_ASSERT_VALUES_EQUAL(shared->links(0).span_id(), owner->span_id());
                }
                for (const auto& span : uploader->Spans) {
                    if (span.trace_id() == shared->trace_id()) {
                        UNIT_ASSERT(span.name() != "Compile query" && span.name() != "Load metadata");
                    }
                }
            }
        }
    }

    Y_UNIT_TEST(ForwardingAndEarlyRejection) {
        auto [runtime, server, sender] = CreateServer(2);
        auto* uploader = RegisterUploader(runtime);
        for (const auto type : {NKikimrKqp::QUERY_TYPE_SQL_DML, NKikimrKqp::QUERY_TYPE_SQL_GENERIC_QUERY}) {
            const auto session = CreateSession(runtime, sender, type);
            for (const ui8 level : {1, 15}) {
                ClearUploader(*uploader);
                ExecSQL(runtime, sender, "SELECT 1;", level, Ydb::StatusIds::SUCCESS, session, 1, type);
                UNIT_ASSERT(uploader->BuildTraceTrees());
                UNIT_ASSERT_VALUES_EQUAL(uploader->Traces.size(), 1u);
                const TFakeWilsonUploader::TOtelSpan* forwarded = nullptr;
                const TFakeWilsonUploader::TOtelSpan* local = nullptr;
                const TFakeWilsonUploader::TOtelSpan* redirect = nullptr;
                size_t hops = 0;
                for (const auto& span : uploader->Spans) {
                    if (span.name() == "KQP redirect") {
                        redirect = &span;
                        continue;
                    }
                    if (span.name() != "Query Proxy") {
                        continue;
                    }
                    ++hops;
                    UNIT_ASSERT(!FindAttribute(span, "ydb.rejected"));
                    UNIT_ASSERT(!FindAttribute(span, "ydb.trace.coverage"));
                    UNIT_ASSERT_VALUES_EQUAL(FindAttribute(span, "ydb.target_node_id")->value().int_value(),
                        runtime.GetNodeId(0));
                    if (FindAttribute(span, "ydb.forwarded")->value().bool_value()) {
                        forwarded = &span;
                    } else {
                        local = &span;
                    }
                }
                UNIT_ASSERT_VALUES_EQUAL(hops, 2u);
                UNIT_ASSERT(forwarded && local);
                UNIT_ASSERT(redirect);
                UNIT_ASSERT_VALUES_EQUAL(FindAttribute(*redirect, "ydb.source_node_id")->value().int_value(), runtime.GetNodeId(1));
                UNIT_ASSERT_VALUES_EQUAL(FindAttribute(*redirect, "ydb.target_node_id")->value().int_value(), runtime.GetNodeId(0));
                UNIT_ASSERT_VALUES_EQUAL(redirect->parent_span_id(), forwarded->span_id());
                UNIT_ASSERT_VALUES_EQUAL(FindAttribute(*forwarded, "node_id")->value().int_value(), runtime.GetNodeId(1));
                UNIT_ASSERT_VALUES_EQUAL(FindAttribute(*local, "node_id")->value().int_value(), runtime.GetNodeId(0));
                UNIT_ASSERT_VALUES_EQUAL(local->parent_span_id(), forwarded->span_id());
                UNIT_ASSERT_VALUES_EQUAL(FindSpan(*uploader, "Query session")->parent_span_id(), local->span_id());
            }
        }
        ClearUploader(*uploader);
        ExecSQL(runtime, sender, "SELECT 1;", 15, Ydb::StatusIds::BAD_SESSION,
            "ydb://session/3?node_id=1&id=missing");
        AssertStatus(*uploader, "Query Proxy", NTraceProto::Status::STATUS_CODE_ERROR);

        for (const auto type : {NKikimrKqp::QUERY_TYPE_SQL_DML, NKikimrKqp::QUERY_TYPE_SQL_GENERIC_QUERY}) {
            ClearUploader(*uploader);
            ExecSQL(runtime, sender, "SELECT 1;", 15, Ydb::StatusIds::BAD_SESSION,
                TStringBuilder() << "ydb://session/3?node_id=" << runtime.GetNodeId(0) << "&id=missing", 1, type);
            UNIT_ASSERT(uploader->BuildTraceTrees());
            UNIT_ASSERT_VALUES_EQUAL(uploader->Spans.size(), 3);
            for (const auto& span : uploader->Spans) {
                if (span.name() == "KQP redirect") {
                    continue;
                }
                UNIT_ASSERT_VALUES_EQUAL(span.name(), "Query Proxy");
                UNIT_ASSERT(FindAttribute(span, "ydb.rejected")->value().bool_value());
                UNIT_ASSERT_VALUES_EQUAL(FindAttribute(span, "ydb.trace.coverage")->value().string_value(), "proxy_only");
            }
        }
    }

    Y_UNIT_TEST(SessionRejectionIsPropagatedAcrossProxies) {
        auto [runtime, server, sender] = CreateServer(2);
        auto* uploader = RegisterUploader(runtime);
        for (const auto type : {NKikimrKqp::QUERY_TYPE_SQL_DML, NKikimrKqp::QUERY_TYPE_SQL_GENERIC_QUERY}) {
            const auto session = CreateSession(runtime, sender, type);
            const auto firstSender = runtime.AllocateEdgeActor();
            TAutoPtr<IEventHandle> compile;
            auto previous = runtime.SetEventFilter([&](TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& ev) {
                if (ev->GetTypeRewrite() == NKqp::TEvKqp::TEvCompileRequest::EventType && !compile) {
                    compile = ev;
                    return true;
                }
                return false;
            });
            auto request = MakeSQLRequest("SELECT 987654;");
            request->Record.MutableRequest()->SetType(type);
            request->Record.MutableRequest()->SetSessionId(session);
            ActorIdToProto(firstSender, request->Record.MutableRequestActorId());
            runtime.Send(new IEventHandle(NKqp::MakeKqpProxyID(runtime.GetNodeId(0)), firstSender, request.Release()));
            TDispatchOptions blocked;
            blocked.FinalEvents.emplace_back([&](IEventHandle&) { return bool(compile); });
            runtime.DispatchEvents(blocked);

            ClearUploader(*uploader);
            ExecSQL(runtime, sender, "SELECT 1;", 15, Ydb::StatusIds::SESSION_BUSY, session, 1, type);
            UNIT_ASSERT(uploader->BuildTraceTrees());
            UNIT_ASSERT_VALUES_EQUAL(uploader->Spans.size(), 3);
            for (const auto& span : uploader->Spans) {
                if (span.name() == "KQP redirect") {
                    continue;
                }
                UNIT_ASSERT_VALUES_EQUAL(span.name(), "Query Proxy");
                UNIT_ASSERT(FindAttribute(span, "ydb.rejected")->value().bool_value());
                UNIT_ASSERT_VALUES_EQUAL(FindAttribute(span, "ydb.trace.coverage")->value().string_value(),
                    "rejected_before_query_state");
            }
            runtime.SetEventFilter(std::move(previous));
            runtime.Send(new IEventHandle(compile->Sender, firstSender, new NGRpcService::TEvClientLost()), 0, true);
            const auto response = runtime.GrabEdgeEventRethrow<NKqp::TEvKqp::TEvQueryResponse>(firstSender);
            UNIT_ASSERT_VALUES_EQUAL(response->Get()->Record.GetYdbStatus(), Ydb::StatusIds::CANCELLED);
        }
    }

    Y_UNIT_TEST(ForwardedTimeoutIsNotAnEarlyRejection) {
        auto [runtime, server, sender] = CreateServer(2);
        auto* uploader = RegisterUploader(runtime);
        const auto proxyId = runtime.GetLocalServiceId(NKqp::MakeKqpProxyID(runtime.GetNodeId(0)), 0);
        for (const auto type : {NKikimrKqp::QUERY_TYPE_SQL_DML, NKikimrKqp::QUERY_TYPE_SQL_GENERIC_QUERY}) {
            const auto session = CreateSession(runtime, sender, type);
            TAutoPtr<IEventHandle> forwarded;
            auto previous = runtime.SetEventFilter([&](TTestActorRuntimeBase&, TAutoPtr<IEventHandle>& ev) {
                if (ev->GetTypeRewrite() == NKqp::TEvKqp::TEvQueryRequest::EventType
                        && ev->GetRecipientRewrite() == proxyId) {
                    forwarded = ev;
                    return true;
                }
                return false;
            });
            ClearUploader(*uploader);
            auto request = MakeSQLRequest("SELECT 1;");
            request->Record.MutableRequest()->SetType(type);
            request->Record.MutableRequest()->SetSessionId(session);
            request->Record.MutableRequest()->SetTimeoutMs(100);
            ExecRequest(runtime, sender, std::move(request), 15, Ydb::StatusIds::TIMEOUT, 1);
            runtime.SetEventFilter(std::move(previous));
            UNIT_ASSERT(forwarded);
            AssertStatus(*uploader, "Query Proxy", NTraceProto::Status::STATUS_CODE_ERROR);
            const auto* proxy = FindSpan(*uploader, "Query Proxy");
            UNIT_ASSERT(!FindAttribute(*proxy, "ydb.rejected"));
            UNIT_ASSERT(!FindAttribute(*proxy, "ydb.trace.coverage"));
        }
    }

    Y_UNIT_TEST(DistributedCommitWaitRoles) {
        NKikimrConfig::TAppConfig config;
        config.MutableTableServiceConfig()->SetEnableIndexStreamWrite(true);
        auto [runtime, server, sender] = CreateServer(1, config);
        ExecSQL(runtime, sender, R"(
            CREATE TABLE `/Root/WaitRoles` (
                Id Uint32, Ref Uint32, PRIMARY KEY (Id),
                INDEX ByRef GLOBAL SYNC ON (Ref)
            );
        )", 0, Ydb::StatusIds::SUCCESS, {}, 0, NKikimrKqp::QUERY_TYPE_SQL_DDL);
        auto* uploader = RegisterUploader(runtime);
        for (const ui8 level : {11, 12}) {
            ClearUploader(*uploader);
            ExecSQL(runtime, sender, TStringBuilder() << "UPSERT INTO `/Root/WaitRoles` (Id, Ref) VALUES ("
                << static_cast<ui32>(level) << "u, 42u);", level);
            const auto* commit = FindSpan(*uploader, "Commit");
            UNIT_ASSERT(commit);
            const auto* complete = FindAttribute(*commit, "ydb.commit.wait_complete");
            if (level < 12) {
                UNIT_ASSERT(!complete);
                continue;
            }
            UNIT_ASSERT(complete && complete->value().bool_value());
            const auto* last = FindAttribute(*commit, "ydb.commit.last_role");
            UNIT_ASSERT(last);
            const auto& role = last->value().string_value();
            UNIT_ASSERT(role == "primary" || role == "sync_index");
            UNIT_ASSERT(FindAttribute(*commit, "ydb.commit.primary_only_us"));
            UNIT_ASSERT(FindAttribute(*commit, "ydb.commit.sync_index_only_us"));
            UNIT_ASSERT(FindAttribute(*commit, "ydb.commit.shared_us"));
            UNIT_ASSERT_VALUES_EQUAL(FindAttribute(*commit, "ydb.commit.unknown_us")->value().int_value(), 0);
        }
    }

    Y_UNIT_TEST(DistributedCommitPhaseOutcomes) {
        auto [runtime, server, sender] = CreateServer();
        CreateShardedTable(server, sender, "/Root", "table-1", 2, false);
        auto* uploader = RegisterUploader(runtime);
        const TString sql = "UPSERT INTO `/Root/table-1` (key, value) VALUES (1u, 10u), (4000000000u, 20u);";
        ExecSQL(runtime, sender, sql);
        AssertStatus(*uploader, "Prepare shards", NTraceProto::Status::STATUS_CODE_OK);
        AssertStatus(*uploader, "Coordinator", NTraceProto::Status::STATUS_CODE_OK);
        AssertStatus(*uploader, "Apply commit", NTraceProto::Status::STATUS_CODE_OK);
        AssertDescendant(*uploader, "Prepare shards", "Commit");
        const auto* prepare = FindSpan(*uploader, "Prepare shards");
        UNIT_ASSERT_VALUES_EQUAL(FindAttribute(*prepare, "ydb.phase")->value().string_value(), "CommitPrepareShards");
        UNIT_ASSERT_VALUES_EQUAL(FindAttribute(*prepare, "ydb.peer.actor.type")->value().string_value(), "DataShard");
        const auto* commit = FindSpan(*uploader, "Commit");
        UNIT_ASSERT_VALUES_EQUAL(FindAttribute(*commit, "ydb.actor.type")->value().string_value(), "TKqpBufferWriteActor");
        for (const auto* name : {"Prepare shards", "Apply commit"}) {
            const auto* phase = FindSpan(*uploader, name);
            UNIT_ASSERT_VALUES_EQUAL(phase->events_size(), 2);
            UNIT_ASSERT(FindAttribute(phase->events(1), "ydb.last_shard")->value().bool_value());
        }
        ClearUploader(*uploader);
        ExecSQL(runtime, sender,
            "INSERT INTO `/Root/table-1` (key, value) VALUES (2u, 10u), (4000000001u, 20u);");
        AssertDescendant(*uploader, "Flush effects", "Commit");
        AssertStatus(*uploader, "Prepare shards", NTraceProto::Status::STATUS_CODE_OK);
        AssertStatus(*uploader, "Apply commit", NTraceProto::Status::STATUS_CODE_OK);
        ClearUploader(*uploader);
        bool injected = false;
        TTestActorRuntimeBase::TEventFilter previous;
        previous = runtime.SetEventFilter([&](TTestActorRuntimeBase& rt, TAutoPtr<IEventHandle>& ev) {
            if (!injected && ev->GetTypeRewrite() == NEvents::TDataEvents::TEvWriteResult::EventType) {
                const auto* result = ev->Get<NEvents::TDataEvents::TEvWriteResult>();
                auto error = NEvents::TDataEvents::TEvWriteResult::BuildError(result->Record.GetOrigin(),
                    result->Record.GetTxId(), NKikimrDataEvents::TEvWriteResult::STATUS_DISK_GROUP_OUT_OF_SPACE,
                    "injected commit failure");
                runtime.Send(new IEventHandle(ev->Recipient, ev->Sender, error.release(), 0, ev->Cookie));
                injected = true;
                return true;
            }
            return previous ? previous(rt, ev) : false;
        });
        ExecSQL(runtime, sender, sql, 15, Ydb::StatusIds::UNAVAILABLE);
        runtime.SetEventFilter(std::move(previous));
        UNIT_ASSERT(injected);
        AssertStatus(*uploader, "Commit", NTraceProto::Status::STATUS_CODE_ERROR);
        AssertStatus(*uploader, "Prepare shards", NTraceProto::Status::STATUS_CODE_ERROR);
        UNIT_ASSERT(!FindSpan(*uploader, "Apply commit"));
    }

    Y_UNIT_TEST(ColumnScanUsesCommonTrace) {
        auto [runtime, server, sender] = CreateServer();
        ExecSQL(runtime, sender, R"(
            CREATE TABLE `/Root/ColumnTable` (
                Key Uint64 NOT NULL,
                Value Uint64,
                PRIMARY KEY (Key)
            ) PARTITION BY HASH(Key) WITH (STORE = COLUMN);
        )", 0, Ydb::StatusIds::SUCCESS, {}, 0, NKikimrKqp::QUERY_TYPE_SQL_DDL);
        ExecSQL(runtime, sender, "UPSERT INTO `/Root/ColumnTable` (Key, Value) VALUES (1u, 10u);",
            0, Ydb::StatusIds::SUCCESS, {}, 0, NKikimrKqp::QUERY_TYPE_SQL_GENERIC_QUERY);
        auto* uploader = RegisterUploader(runtime);
        for (const auto type : {NKikimrKqp::QUERY_TYPE_SQL_SCAN, NKikimrKqp::QUERY_TYPE_SQL_GENERIC_QUERY}) {
            ClearUploader(*uploader);
            ExecSQL(runtime, sender, "SELECT SUM(Value) FROM `/Root/ColumnTable`;",
                15, Ydb::StatusIds::SUCCESS, {}, 0, type);
            UNIT_ASSERT(uploader->BuildTraceTrees());
            UNIT_ASSERT_VALUES_EQUAL(uploader->Traces.size(), 1u);
            AssertDescendant(*uploader, "Scan shard", "Scan table");
            AssertDescendant(*uploader, "Scan table", "Execute plan");
            AssertDescendant(*uploader, "Scan table", "Stage: ");
            AssertDescendant(*uploader, "Task: ", "Stage: ");
            AssertStatus(*uploader, "Scan shard", NTraceProto::Status::STATUS_CODE_OK);
            AssertStatus(*uploader, "Scan table", NTraceProto::Status::STATUS_CODE_OK);
            const auto* metadata = FindSpan(*uploader, "Metadata");
            UNIT_ASSERT(metadata);
            UNIT_ASSERT_VALUES_EQUAL(FindAttribute(*metadata, "ydb.phase")->value().string_value(), "ResolveMetadata");
            UNIT_ASSERT_VALUES_EQUAL(FindAttribute(*metadata, "ydb.peer.actor.type")->value().string_value(), "SchemeCache");
            const auto* shard = FindSpan(*uploader, "Scan shard");
            UNIT_ASSERT(FindAttribute(*shard, "ydb.shard_id"));
            UNIT_ASSERT(FindAttribute(*shard, "ydb.node_id"));
            UNIT_ASSERT(FindAttribute(*shard, "ydb.cpu_us"));
            UNIT_ASSERT(FindAttribute(*shard, "ydb.wait_us"));
            UNIT_ASSERT(FindAttribute(*shard, "ydb.finished")->value().bool_value());
        }
    }

    Y_UNIT_TEST(JoinAndAggregateDiagnosticsMatchTaskReports) {
        auto [runtime, server, sender] = CreateServer(2);
        CreateShardedTable(server, sender, "/Root", "table-1", 2, false);
        ExecSQL(runtime, sender,
            "UPSERT INTO `/Root/table-1` (key, value) VALUES (1u, 10u), (2u, 20u), (4000000000u, 10u);", 0);
        auto* uploader = RegisterUploader(runtime);
        const TString sql = R"(
            PRAGMA ydb.CostBasedOptimizationLevel='0';
            PRAGMA ydb.HashJoinMode='graceandself';
            SELECT a.value AS v, COUNT(*) AS n FROM `/Root/table-1` AS a
            FULL JOIN `/Root/table-1` AS b ON a.value = b.value GROUP BY a.value;
        )";
        for (const auto type : {NKikimrKqp::QUERY_TYPE_SQL_DML, NKikimrKqp::QUERY_TYPE_SQL_GENERIC_QUERY}) {
            for (const ui8 level : {6, 10}) {
                ClearUploader(*uploader);
                std::map<TActorId, NYql::NDqProto::TDqTaskStats> tasks;
                bool taskStatsIncomplete = false;
                const auto observer = runtime.AddObserver<NYql::NDq::TEvDqCompute::TEvState>(
                    [&](NYql::NDq::TEvDqCompute::TEvState::TPtr& ev) {
                        const auto& state = ev->Get()->Record;
                        if (state.GetState() == NYql::NDqProto::COMPUTE_STATE_FINISHED && state.GetStats().TasksSize() == 1) {
                            tasks[ev->Sender] = state.GetStats().GetTasks(0);
                            const auto& task = tasks.at(ev->Sender);
                            taskStatsIncomplete |= !state.GetStats().GetDurationUs()
                                && (!task.GetStartTimeMs() || task.GetFinishTimeMs() < task.GetStartTimeMs());
                        }
                    });
                ExecSQL(runtime, sender, sql, level, Ydb::StatusIds::SUCCESS, {}, 0, type);
                UNIT_ASSERT(uploader->BuildTraceTrees());
                UNIT_ASSERT(!tasks.empty());
                ui64 cpu = 0, input = 0, output = 0, wait = 0;
                std::map<ui32, std::map<ui32, ui64>> nodesByStage;
                for (const auto& [actor, task] : tasks) {
                    ++nodesByStage[task.GetStageId()][actor.NodeId()];
                    cpu += task.GetCpuTimeUs();
                    input += task.GetInputRows();
                    output += task.GetOutputRows();
                    wait += task.GetWaitInputTimeUs() + task.GetWaitOutputTimeUs();
                }
                const auto* query = FindSpan(*uploader, "Query session");
                UNIT_ASSERT_VALUES_EQUAL(FindAttribute(*query, "ydb.wait_us")->value().int_value(), wait);
                UNIT_ASSERT(!FindAttribute(*query, "ydb.task_stats_incomplete")->value().bool_value());
                if (const auto* execution = FindSpan(*uploader, "Execute plan")) {
                    UNIT_ASSERT_VALUES_EQUAL(FindAttribute(*execution, "ydb.task_duration_incomplete")->value().bool_value(),
                        taskStatsIncomplete);
                }
                ui64 reported = 0, stageCpu = 0, stageInput = 0, stageOutput = 0;
                bool hasJoin = false, hasAggregate = false;
                for (const auto& event : StageSpans(*uploader)) {
                    reported += FindAttribute(event, "ydb.reported_tasks")->value().int_value();
                    stageCpu += FindAttribute(event, "ydb.cpu_us")->value().int_value();
                    stageInput += FindAttribute(event, "ydb.input_rows")->value().int_value();
                    stageOutput += FindAttribute(event, "ydb.output_rows")->value().int_value();
                    for (const auto& operation : FindAttribute(event, "ydb.stage.operations")->value().array_value().values()) {
                        hasJoin |= operation.string_value() == "Join";
                        hasAggregate |= operation.string_value() == "Aggregate";
                    }
                    TStringBuilder nodes;
                    const auto stageId = FindAttribute(event, "ydb.stage_id")->value().int_value();
                    for (const auto& taskSpan : uploader->Spans) {
                        const auto* taskStage = FindAttribute(taskSpan, "ydb.stage_id");
                        if (taskSpan.name().StartsWith("Task: ") && taskStage
                                && taskStage->value().int_value() == stageId) {
                            const auto* operations = FindAttribute(taskSpan, "ydb.task.operations");
                            UNIT_ASSERT(operations);
                            UNIT_ASSERT_VALUES_EQUAL(taskSpan.parent_span_id(), event.span_id());
                            UNIT_ASSERT_VALUES_EQUAL(taskSpan.trace_id(), event.trace_id());
                            UNIT_ASSERT(taskSpan.start_time_unix_nano() >= event.start_time_unix_nano());
                            UNIT_ASSERT(taskSpan.end_time_unix_nano() <= event.end_time_unix_nano());
                            UNIT_ASSERT_VALUES_EQUAL(operations->value().SerializeAsString(),
                                FindAttribute(event, "ydb.stage.operations")->value().SerializeAsString());
                        }
                    }
                    for (const auto& [node, count] : nodesByStage.at(stageId)) {
                        if (nodes) {
                            nodes << ",";
                        }
                        nodes << node << ":" << count;
                    }
                    UNIT_ASSERT_VALUES_EQUAL(FindAttribute(event, "ydb.tasks_by_node")->value().string_value(), nodes);
                    UNIT_ASSERT_VALUES_EQUAL(FindAttribute(event, "ydb.tasks")->value().int_value(),
                        FindAttribute(event, "ydb.reported_tasks")->value().int_value());
                }
                if (level == TComponentTracingLevels::TQueryProcessor::Basic) {
                    UNIT_ASSERT_VALUES_EQUAL(reported, 0);
                } else {
                    UNIT_ASSERT_C(hasJoin && hasAggregate, uploader->PrintTraces());
                    UNIT_ASSERT_VALUES_EQUAL(reported, tasks.size());
                    UNIT_ASSERT_VALUES_EQUAL(stageCpu, cpu);
                    UNIT_ASSERT_VALUES_EQUAL(stageInput, input);
                    UNIT_ASSERT_VALUES_EQUAL(stageOutput, output);
                }
            }
        }
    }

    Y_UNIT_TEST(SortedAndConstantTasksPreserveAvailableTiming) {
        auto [runtime, server, sender] = CreateServer(2);
        CreateShardedTable(server, sender, "/Root", "table-1", 2, false);
        ExecSQL(runtime, sender,
            "UPSERT INTO `/Root/table-1` (key, value) VALUES (1u, 10u), (4000000000u, 20u);", 0);
        auto* uploader = RegisterUploader(runtime);
        const std::vector<TString> queries = {
            "SELECT key, value FROM `/Root/table-1` ORDER BY value;",
            "SELECT key, value FROM `/Root/table-1` WHERE value = 123u ORDER BY value;",
            "UPSERT INTO `/Root/table-1` (key, value) VALUES (2u, 30u), (4000000001u, 40u);",
        };
        for (const auto type : {NKikimrKqp::QUERY_TYPE_SQL_DML, NKikimrKqp::QUERY_TYPE_SQL_GENERIC_QUERY}) {
            for (const ui8 level : {6, 10}) {
                for (const auto& sql : queries) {
                    ClearUploader(*uploader);
                    size_t finishedTasks = 0;
                    size_t timedTasks = 0;
                    const auto observer = runtime.AddObserver<NYql::NDq::TEvDqCompute::TEvState>(
                        [&](NYql::NDq::TEvDqCompute::TEvState::TPtr& ev) {
                            const auto& state = ev->Get()->Record;
                            if (state.GetState() != NYql::NDqProto::COMPUTE_STATE_FINISHED) {
                                return;
                            }
                            UNIT_ASSERT_VALUES_EQUAL_C(state.GetStats().TasksSize(), 1, sql);
                            const auto& task = state.GetStats().GetTasks(0);
                            timedTasks += state.GetStats().GetDurationUs()
                                || (task.GetStartTimeMs() && task.GetFinishTimeMs() >= task.GetStartTimeMs());
                            ++finishedTasks;
                        });
                    ExecSQL(runtime, sender, sql, level, Ydb::StatusIds::SUCCESS, {}, 0, type);
                    UNIT_ASSERT_C(finishedTasks, sql);
                    const auto* query = FindSpan(*uploader, "Query session");
                    UNIT_ASSERT(query);
                    UNIT_ASSERT_C(!FindAttribute(*query, "ydb.task_stats_incomplete")->value().bool_value(), sql);
                    size_t reported = 0;
                    size_t timed = 0;
                    for (const auto& event : StageSpans(*uploader)) {
                        reported += FindAttribute(event, "ydb.reported_tasks")->value().int_value();
                        timed += FindAttribute(event, "ydb.timed_tasks")->value().int_value();
                    }
                    if (level >= TComponentTracingLevels::TQueryProcessor::Detailed) {
                        UNIT_ASSERT_VALUES_EQUAL_C(reported, finishedTasks, sql);
                        UNIT_ASSERT_VALUES_EQUAL_C(timed, timedTasks, sql);
                    } else {
                        UNIT_ASSERT_VALUES_EQUAL(reported, 0);
                    }
                }
            }
        }
    }

    Y_UNIT_TEST(LookupLifecycleSeparatesSummaryAndDetailedEvents) {
        NKikimrConfig::TAppConfig config;
        config.MutableTableServiceConfig()->SetEnableKqpDataQueryStreamIdxLookupJoin(true);
        auto [runtime, server, sender] = CreateServer(1, config);
        CreateShardedTable(server, sender, "/Root", "table-1", 1, false);
        ExecSQL(runtime, sender, "UPSERT INTO `/Root/table-1` (key, value) VALUES (1u, 10u);", 0);
        auto* uploader = RegisterUploader(runtime);
        for (ui8 level : {0, 6, 10, 12}) {
            ClearUploader(*uploader);
            ExecSQL(runtime, sender, R"(
                $keys = AsList(AsStruct(1u AS key), AsStruct(4000000000u AS key));
                SELECT b.value FROM AS_TABLE($keys) AS a JOIN `/Root/table-1` AS b ON a.key = b.key;
            )", level);
            const auto* lookup = FindSpan(*uploader, "Lookup rows");
            if (!level) {
                UNIT_ASSERT(!lookup);
                continue;
            }
            UNIT_ASSERT(lookup);
            UNIT_ASSERT(FindAttribute(*lookup, "ydb.lookup.upstream_eof_observed")->value().bool_value());
            UNIT_ASSERT(FindAttribute(*lookup, "ydb.lookup.finished_reported")->value().bool_value());
            bool state = false;
            bool perRead = false;
            for (const auto& event : lookup->events()) {
                state |= event.name() == "lookup poll returned";
                perRead |= event.name() == "lookup read result handled";
            }
            UNIT_ASSERT_VALUES_EQUAL(state, level >= 10);
            UNIT_ASSERT_VALUES_EQUAL(perRead, level >= 12);
        }
    }

    Y_UNIT_TEST_TWIN(RetriedReadAppearsInTaskDiagnostics, Lookup) {
        NKikimrConfig::TAppConfig config;
        config.MutableTableServiceConfig()->SetEnableKqpDataQueryStreamIdxLookupJoin(true);
        auto [runtime, server, sender] = CreateServer(1, config);
        CreateShardedTable(server, sender, "/Root", "table-1", 1, false);
        ExecSQL(runtime, sender, "UPSERT INTO `/Root/table-1` (key, value) VALUES (1u, 10u);", 0);
        auto* uploader = RegisterUploader(runtime);
        for (const auto type : {NKikimrKqp::QUERY_TYPE_SQL_DML, NKikimrKqp::QUERY_TYPE_SQL_GENERIC_QUERY}) {
            ClearUploader(*uploader);
            bool interrupted = false;
            TTestActorRuntimeBase::TEventFilter previous;
            previous = runtime.SetEventFilter([&](TTestActorRuntimeBase& rt, TAutoPtr<IEventHandle>& ev) {
                if (!interrupted && ev->TraceId && ev->GetTypeRewrite() == TEvPipeCache::TEvForward::EventType) {
                    const auto* forward = ev->Get<TEvPipeCache::TEvForward>();
                    if (forward->Ev->Type() == TEvDataShard::TEvRead::EventType) {
                        runtime.Send(IEventHandle::Create(ev->Sender, ev->Recipient,
                            NActors::NewEvent<TEvPipeCache::TEvDeliveryProblem>(forward->TabletId, true)), 0, true);
                        interrupted = true;
                        return true;
                    }
                }
                return previous ? previous(rt, ev) : false;
            });
            ExecSQL(runtime, sender, Lookup ? R"(
                $keys = AsList(AsStruct(1u AS key), AsStruct(4000000000u AS key));
                SELECT b.value FROM AS_TABLE($keys) AS a JOIN `/Root/table-1` AS b ON a.key = b.key;
            )" : "SELECT SUM(value) FROM `/Root/table-1`;",
                15, Ydb::StatusIds::SUCCESS, {}, 0, type);
            runtime.SetEventFilter(std::move(previous));
            UNIT_ASSERT(interrupted);
            UNIT_ASSERT(uploader->BuildTraceTrees());
            const auto* read = FindSpan(*uploader, Lookup ? "Lookup rows" : "Read table");
            UNIT_ASSERT(read);
            UNIT_ASSERT_VALUES_EQUAL(FindAttribute(*read, "ydb.read_retries")->value().int_value(), 1);
            AssertDescendant(*uploader, "Datashard.Read", "Read shard");
            AssertDescendant(*uploader, "Datashard.Read", read->name());
            bool shardRetried = false;
            for (const auto& event : read->events()) {
                shardRetried |= event.name() == "Shard read statistics"
                    && FindAttribute(event, "ydb.read_retries")->value().int_value() == 1
                    && FindAttribute(event, "ydb.reads")->value().int_value() == 2;
            }
            UNIT_ASSERT(shardRetried);
            bool taskRetried = false;
            for (const auto& event : StageSpans(*uploader)) {
                for (const auto& task : FindAttribute(event, "ydb.ranked_tasks")->value().array_value().values()) {
                    for (const auto& attr : task.kvlist_value().values()) {
                        taskRetried |= attr.key() == "ydb.read_retries" && attr.value().int_value() == 1;
                    }
                }
            }
            UNIT_ASSERT(taskRetried);
        }
    }

    Y_UNIT_TEST(FailedTaskMarksDiagnosticsFailed) {
        auto [runtime, server, sender] = CreateServer();
        CreateShardedTable(server, sender, "/Root", "table-1", 2, false);
        ExecSQL(runtime, sender, "UPSERT INTO `/Root/table-1` (key, value) VALUES (1u, 10u), (4000000000u, 20u);", 0);
        auto* uploader = RegisterUploader(runtime);
        for (const auto type : {NKikimrKqp::QUERY_TYPE_SQL_DML, NKikimrKqp::QUERY_TYPE_SQL_GENERIC_QUERY}) {
            ClearUploader(*uploader);
            bool failed = false;
            const auto observer = runtime.AddObserver<NYql::NDq::TEvDqCompute::TEvState>(
                [&](NYql::NDq::TEvDqCompute::TEvState::TPtr& ev) {
                    failed |= ev->Get()->Record.GetState() == NYql::NDqProto::COMPUTE_STATE_FAILURE;
                });
            ExecSQL(runtime, sender,
                "SELECT Ensure(value, value = 0u, 'execution failed') FROM `/Root/table-1`;",
                15, Ydb::StatusIds::PRECONDITION_FAILED, {}, 0, type);
            UNIT_ASSERT(failed);
            AssertStatus(*uploader, "Query session", NTraceProto::Status::STATUS_CODE_ERROR);
            const auto* execution = FindSpan(*uploader, "Execute plan");
            const auto* query = FindSpan(*uploader, "Query session");
            UNIT_ASSERT(execution && query);
            UNIT_ASSERT(!FindAttribute(*execution, "ydb.task_stats_incomplete")->value().bool_value());
            UNIT_ASSERT(FindAttribute(*execution, "ydb.task_stats_failed")->value().bool_value());
            UNIT_ASSERT(!FindAttribute(*query, "ydb.task_stats_incomplete")->value().bool_value());
            UNIT_ASSERT(FindAttribute(*query, "ydb.task_stats_failed")->value().bool_value());
            UNIT_ASSERT(std::ranges::any_of(StageSpans(*uploader), [](const auto& event) {
                return FindAttribute(event, "ydb.failed_tasks")->value().int_value() > 0;
            }));
        }
    }

    Y_UNIT_TEST(SpillingReportsFollowRequestedStatsMode) {
        NKikimrConfig::TAppConfig config;
        auto& tableService = *config.MutableTableServiceConfig();
        tableService.SetEnableQueryServiceSpilling(true);
        tableService.SetEnableSpillingInHashJoinShuffleConnections(false);
        auto& memory = *tableService.MutableResourceManager();
        memory.SetMkqlLightProgramMemoryLimit(100);
        memory.SetMkqlHeavyProgramMemoryLimit(300);
        memory.SetSpillingPercent(0.01);
        auto& spilling = *tableService.MutableSpillingServiceConfig()->MutableLocalFileConfig();
        spilling.SetEnable(true);
        spilling.SetRoot("./spilling/");
        MakeDirIfNotExist("./spilling");
        auto [runtime, server, sender] = CreateServer(1, config);
        // Local file spilling does IO on real threads. Keep the legacy real waits,
        // so that simulated time does not run ahead of spilling operations.
        runtime.SetFastSimulatedTime(false);
        ExecSQL(runtime, sender, "CREATE TABLE `/Root/SpillData` (Key Uint64, Value String, PRIMARY KEY (Key));",
            0, Ydb::StatusIds::SUCCESS, {}, 0, NKikimrKqp::QUERY_TYPE_SQL_DDL);
        for (ui32 i = 0; i < 128; ++i) {
            ExecSQL(runtime, sender, TStringBuilder() << "UPSERT INTO `/Root/SpillData` (Key, Value) VALUES ("
                << i << "u, '" << TString(200000 + i, 'a' + i % 26) << "');", 0);
        }
        auto* uploader = RegisterUploader(runtime);
        NKqp::TKqpCounters counters(runtime.GetAppData().Counters);
        for (const auto type : {NKikimrKqp::QUERY_TYPE_SQL_SCAN, NKikimrKqp::QUERY_TYPE_SQL_GENERIC_QUERY}) {
            for (const bool full : {false, true}) {
                ClearUploader(*uploader);
                std::map<TActorId, ui64> taskSpills;
                const auto writesBefore = counters.ComputeSpilling.WriteBlobs->Val();
                const auto readsBefore = counters.ComputeSpilling.ReadBlobs->Val();
                const auto tasks = runtime.AddObserver<NKqp::TEvKqpNode::TEvStartKqpTasksRequest>(
                    [&](NKqp::TEvKqpNode::TEvStartKqpTasksRequest::TPtr& ev) {
                        UNIT_ASSERT_VALUES_EQUAL(static_cast<int>(ev->Get()->Record.GetRuntimeSettings().GetStatsMode()),
                            static_cast<int>(full ? NYql::NDqProto::DQ_STATS_MODE_FULL : NYql::NDqProto::DQ_STATS_MODE_BASIC));
                    });
                const auto states = runtime.AddObserver<NYql::NDq::TEvDqCompute::TEvState>(
                    [&](NYql::NDq::TEvDqCompute::TEvState::TPtr& ev) {
                        const auto& state = ev->Get()->Record;
                        if (state.GetState() == NYql::NDqProto::COMPUTE_STATE_FINISHED) {
                            ui64 bytes = 0;
                            for (const auto& task : state.GetStats().GetTasks()) {
                                bytes += task.GetSpillingComputeWriteBytes() + task.GetSpillingChannelWriteBytes();
                            }
                            taskSpills[ev->Sender] = bytes;
                        }
                    });
                auto request = MakeSQLRequest(R"(
                    PRAGMA ydb.EnableSpillingNodes='GraceJoin';
                    PRAGMA ydb.CostBasedOptimizationLevel='0';
                    PRAGMA ydb.HashJoinMode='graceandself';
                    SELECT COUNT(*) FROM `/Root/SpillData` AS a
                    FULL JOIN `/Root/SpillData` AS b ON a.Value = b.Value;
                )");
                request->Record.MutableRequest()->SetType(type);
                request->Record.MutableRequest()->SetCollectStats(full
                    ? Ydb::Table::QueryStatsCollection::STATS_COLLECTION_FULL
                    : Ydb::Table::QueryStatsCollection::STATS_COLLECTION_NONE);
                if (type == NKikimrKqp::QUERY_TYPE_SQL_SCAN) {
                    request->Record.MutableRequest()->ClearTxControl();
                }
                ExecRequest(runtime, sender, std::move(request));
                UNIT_ASSERT(counters.ComputeSpilling.WriteBlobs->Val() > writesBefore);
                UNIT_ASSERT(counters.ComputeSpilling.ReadBlobs->Val() > readsBefore);
                UNIT_ASSERT(!taskSpills.empty());
                ui64 spilledBytes = 0;
                for (const auto& [actor, bytes] : taskSpills) {
                    spilledBytes += bytes;
                }
                UNIT_ASSERT_VALUES_EQUAL(spilledBytes > 0, full);
                UNIT_ASSERT(uploader->BuildTraceTrees());
                const auto* query = FindSpan(*uploader, "Query session");
                UNIT_ASSERT(query);
                UNIT_ASSERT_VALUES_EQUAL(FindAttribute(*query, "ydb.spilled_bytes_available")->value().bool_value(), full);
                UNIT_ASSERT_VALUES_EQUAL(FindAttribute(*query, "ydb.spilled_bytes")->value().int_value(), spilledBytes);
            }
        }
    }

    Y_UNIT_TEST(IndexMetadataPurposeAndBufferReads) {
        NKikimrConfig::TAppConfig config;
        config.MutableTableServiceConfig()->SetEnableIndexStreamWrite(true);
        config.MutableTableServiceConfig()->MutableIteratorReadsRetrySettings()->SetMaxShardRetries(0);
        config.MutableTableServiceConfig()->MutableIteratorReadsRetrySettings()->SetMaxShardResolves(3);
        auto [runtime, server, sender] = CreateServer(1, config);
        ExecSQL(runtime, sender, R"(
            CREATE TABLE `/Root/UniqueValues` (
                Key Uint32,
                Value Uint32 NOT NULL,
                PRIMARY KEY (Key),
                INDEX ValueIndex GLOBAL UNIQUE SYNC ON (Value)
            );
        )", 0, Ydb::StatusIds::SUCCESS, {}, 0, NKikimrKqp::QUERY_TYPE_SQL_DDL);
        auto* uploader = RegisterUploader(runtime);
        const auto type = NKikimrKqp::QUERY_TYPE_SQL_DML;
        const auto sessionId = CreateSession(runtime, sender, type);
        TVector<NWilson::TTraceId> resolveParents;
        const auto resolves = runtime.AddObserver<TEvTxProxySchemeCache::TEvResolveKeySet>(
            [&](TEvTxProxySchemeCache::TEvResolveKeySet::TPtr& ev) {
                resolveParents.emplace_back(ev->TraceId);
            });
        bool retriedLookup = false;
        const auto readResults = runtime.AddObserver<TEvDataShard::TEvReadResult>(
            [&](TEvDataShard::TEvReadResult::TPtr& ev) {
                if (!retriedLookup && runtime.FindActorName(ev->GetRecipientRewrite()) == "KQP_BUFFER_LOOKUP_ACTOR") {
                    ev->Get()->Record.MutableStatus()->SetCode(Ydb::StatusIds::INTERNAL_ERROR);
                    retriedLookup = true;
                }
            });
        ClearUploader(*uploader);
        auto request = MakeSQLRequest(
            "UPSERT INTO `/Root/UniqueValues` (Key, Value) VALUES (1u, 10u); "
            "SELECT * FROM `/Root/UniqueValues` WHERE Key = 1u;");
        auto& query = *request->Record.MutableRequest();
        query.SetType(type);
        query.SetSessionId(sessionId);
        query.MutableTxControl()->set_commit_tx(true);
        ExecRequest(runtime, sender, std::move(request), 15);

        UNIT_ASSERT(std::ranges::any_of(uploader->Spans, [](const auto& span) {
            const auto* purpose = FindAttribute(span, "ydb.compile_dependency.purpose");
            return purpose && purpose->value().string_value() == "index_implementation";
        }));
        AssertStatus(*uploader, "Check rows", NTraceProto::Status::STATUS_CODE_OK);
        UNIT_ASSERT(retriedLookup);
        UNIT_ASSERT_C(std::ranges::any_of(resolveParents, [&](const auto& parent) {
            return std::ranges::any_of(uploader->Spans, [&](const auto& span) {
                return span.name() == "Check rows"
                    && TString(static_cast<const char*>(parent.GetTraceIdPtr()), parent.GetTraceIdSize()) == span.trace_id()
                    && TString(static_cast<const char*>(parent.GetSpanIdPtr()), parent.GetSpanIdSize()) == span.span_id();
            });
        }), uploader->PrintTraces());
        UNIT_ASSERT_C(std::ranges::any_of(uploader->Spans, [](const auto& span) {
            return span.name() == "Check rows" && std::ranges::any_of(span.events(), [](const auto& event) {
                return event.name() == "Shard read statistics";
            });
        }), uploader->PrintTraces());
        const auto* bufferRows = FindSpan(*uploader, "Buffer rows");
        UNIT_ASSERT(bufferRows);
        UNIT_ASSERT_VALUES_EQUAL(static_cast<int>(bufferRows->status().code()),
            static_cast<int>(NTraceProto::Status::STATUS_CODE_OK));
    }

    Y_UNIT_TEST(ReadCommittedLockTracePropagation) {
        NKikimrConfig::TAppConfig config;
        config.MutableTableServiceConfig()->SetEnableReadCommittedIsolation(true);
        config.MutableTableServiceConfig()->MutableIteratorReadsRetrySettings()->SetMaxShardRetries(0);
        config.MutableTableServiceConfig()->MutableIteratorReadsRetrySettings()->SetMaxShardResolves(3);
        auto [runtime, server, sender] = CreateServer(1, config);
        CreateShardedTable(server, sender, "/Root", "table-1", 1, false);
        ExecSQL(runtime, sender, "UPSERT INTO `/Root/table-1` (key, value) VALUES (1u, 10u);", 0);
        auto* uploader = RegisterUploader(runtime);
        for (const TString sql : {
                "UPDATE `/Root/table-1` SET value = 20u WHERE key > 0u;",
                "UPSERT INTO `/Root/table-1` (key, value) VALUES (1u, 30u);"}) {
            ClearUploader(*uploader);
            NWilson::TTraceId queryParent;
            size_t locks = 0;
            const auto requests = runtime.AddObserver<NKqp::TEvKqp::TEvQueryRequest>(
                [&](NKqp::TEvKqp::TEvQueryRequest::TPtr& ev) {
                    if (ev->Sender == sender) {
                        queryParent = NWilson::TTraceId(ev->TraceId);
                    }
                });
            const auto lockRequests = runtime.AddObserver<NEvents::TDataEvents::TEvLockRows>(
                [&](NEvents::TDataEvents::TEvLockRows::TPtr& ev) {
                    UNIT_ASSERT(ev->TraceId);
                    UNIT_ASSERT(ev->TraceId.IsSameTrace(queryParent));
                    ++locks;
                });
            TVector<NWilson::TTraceId> resolveParents;
            const auto resolves = runtime.AddObserver<TEvTxProxySchemeCache::TEvResolveKeySet>(
                [&](TEvTxProxySchemeCache::TEvResolveKeySet::TPtr& ev) {
                    resolveParents.emplace_back(ev->TraceId);
                });
            bool retriedLock = false;
            const auto lockResults = runtime.AddObserver<NEvents::TDataEvents::TEvLockRowsResult>(
                [&](NEvents::TDataEvents::TEvLockRowsResult::TPtr& ev) {
                    if (!retriedLock && runtime.FindActorName(ev->GetRecipientRewrite()) == "KQP_BUFFER_LOCK_ACTOR") {
                        UNIT_ASSERT(ev->TraceId.IsSameTrace(queryParent));
                        ev->Get()->Record.SetStatus(NKikimrDataEvents::TEvLockRowsResult::STATUS_WRONG_SHARD_STATE);
                        retriedLock = true;
                    }
                });
            auto request = MakeSQLRequest(sql);
            request->Record.MutableRequest()->SetType(NKikimrKqp::QUERY_TYPE_SQL_GENERIC_QUERY);
            request->Record.MutableRequest()->MutableTxControl()->mutable_begin_tx()->mutable_read_committed_read_write();
            ExecRequest(runtime, sender, std::move(request));
            UNIT_ASSERT_C(locks > 0, sql);
            if (sql.StartsWith("UPDATE")) {
                // UPDATE locks the selected keys in StreamLookup before writing through the buffer.
                UNIT_ASSERT_C(std::ranges::any_of(uploader->Spans, [&](const auto& span) {
                    if (span.name() != "Datashard.LockRows") {
                        return false;
                    }
                    const auto* parent = FindParent(*uploader, span);
                    return parent && parent->name() == "Lookup rows";
                }), uploader->PrintTraces());
            }
            if (sql.StartsWith("UPSERT")) {
                UNIT_ASSERT(retriedLock);
                const auto* lock = FindSpan(*uploader, "Lock rows");
                UNIT_ASSERT_C(lock, uploader->PrintTraces());
                AssertStatus(*uploader, "Lock rows", NTraceProto::Status::STATUS_CODE_OK);
                AssertStatus(*uploader, "Datashard.LockRows", NTraceProto::Status::STATUS_CODE_OK);
                const auto* shardLock = FindSpan(*uploader, "Datashard.LockRows");
                UNIT_ASSERT_C(FindParent(*uploader, *shardLock) == lock, uploader->PrintTraces());
                UNIT_ASSERT_C(std::ranges::any_of(uploader->Spans, [&](const auto& span) {
                    return span.name() == "Tablet.Transaction" && span.trace_id() == shardLock->trace_id()
                        && span.parent_span_id() == shardLock->span_id();
                }), uploader->PrintTraces());
                UNIT_ASSERT_VALUES_EQUAL(std::ranges::count_if(uploader->Spans, [](const auto& span) {
                    return span.name() == "Lock rows";
                }), 1);
                UNIT_ASSERT(std::ranges::any_of(resolveParents, [&](const auto& parent) {
                    return TString(static_cast<const char*>(parent.GetTraceIdPtr()), parent.GetTraceIdSize()) == lock->trace_id()
                        && TString(static_cast<const char*>(parent.GetSpanIdPtr()), parent.GetSpanIdSize()) == lock->span_id();
                }));
            }
        }
    }

    Y_UNIT_TEST(BufferLockAndLookupTraceIntervals) {
        NKikimrConfig::TAppConfig config;
        config.MutableTableServiceConfig()->SetEnableReadCommittedIsolation(true);
        config.MutableTableServiceConfig()->SetEnableIndexStreamWrite(true);
        auto [runtime, server, sender] = CreateServer(1, config);
        ExecSQL(runtime, sender, R"(
            CREATE TABLE `/Root/T` (k Uint32, v Uint32, p Uint32, PRIMARY KEY (k));
        )", 0, Ydb::StatusIds::SUCCESS, {}, 0, NKikimrKqp::QUERY_TYPE_SQL_DDL);
        ExecSQL(runtime, sender, "UPSERT INTO `/Root/T` (k, v, p) VALUES (1u, 10u, 42u);", 0);
        auto* uploader = RegisterUploader(runtime);

        // Read Committed locks the key before looking up the omitted RETURNING column.
        auto request = MakeSQLRequest("UPSERT INTO `/Root/T` (k, v) VALUES (1u, 20u) RETURNING p;");
        request->Record.MutableRequest()->SetType(NKikimrKqp::QUERY_TYPE_SQL_GENERIC_QUERY);
        request->Record.MutableRequest()->MutableTxControl()->mutable_begin_tx()->mutable_read_committed_read_write();
        ExecRequest(runtime, sender, std::move(request));

        const auto* lock = FindSpan(*uploader, "Lock rows");
        const auto* lookup = FindSpan(*uploader, "Check rows");
        const auto* write = FindSpan(*uploader, "Datashard.WriteTransaction");
        UNIT_ASSERT_C(lock && lookup && write, uploader->PrintTraces());
        AssertDescendant(*uploader, "Lock rows", "Buffer lock actor");
        AssertDescendant(*uploader, "Check rows", "Buffer lookup actor");
        UNIT_ASSERT_C(lock->end_time_unix_nano() <= lookup->start_time_unix_nano(), uploader->PrintTraces());
        UNIT_ASSERT_C(lookup->end_time_unix_nano() <= write->start_time_unix_nano(), uploader->PrintTraces());
    }

    Y_UNIT_TEST(SnapshotTraceEndsWithCancelledQuery) {
        auto [runtime, server, sender] = CreateServer();
        CreateShardedTable(server, sender, "/Root", "table-1", 1, false);
        auto* uploader = RegisterUploader(runtime);
        for (const auto type : {NKikimrKqp::QUERY_TYPE_SQL_DML, NKikimrKqp::QUERY_TYPE_SQL_GENERIC_QUERY}) {
            const auto sessionId = CreateSession(runtime, sender, type);
            auto makeRequest = [&] {
                auto request = MakeSQLRequest("SELECT * FROM `/Root/table-1`;");
                auto& query = *request->Record.MutableRequest();
                query.SetType(type);
                query.SetSessionId(sessionId);
                query.MutableTxControl()->set_commit_tx(false);
                ActorIdToProto(sender, request->Record.MutableRequestActorId());
                return request;
            };

            ClearUploader(*uploader);
            TAutoPtr<IEventHandle> blockedSnapshot;
            NWilson::TTraceId snapshotParent;
            TActorId snapshotManager;
            bool snapshotForwarded = false;
            TTestActorRuntimeBase::TEventFilter previous;
            previous = runtime.SetEventFilter([&](TTestActorRuntimeBase& rt, TAutoPtr<IEventHandle>& ev) {
                if (ev->GetTypeRewrite() == NKqp::TEvKqpSnapshot::TEvCreateSnapshotRequest::EventType) {
                    UNIT_ASSERT(ev->TraceId);
                    snapshotParent = NWilson::TTraceId(ev->TraceId);
                    snapshotManager = ev->Recipient;
                }
                if (ev->GetTypeRewrite() == NLongTxService::TEvLongTxService::TEvAcquireReadSnapshot::EventType
                        && ev->Sender == snapshotManager) {
                    UNIT_ASSERT(ev->TraceId);
                    UNIT_ASSERT(TString(static_cast<const char*>(ev->TraceId.GetTraceIdPtr()), ev->TraceId.GetTraceIdSize())
                        == TString(static_cast<const char*>(snapshotParent.GetTraceIdPtr()), snapshotParent.GetTraceIdSize()));
                    UNIT_ASSERT_VALUES_EQUAL(ev->Get<NLongTxService::TEvLongTxService::TEvAcquireReadSnapshot>()->SessionId, sessionId);
                    snapshotForwarded = true;
                }
                if (!blockedSnapshot && ev->GetTypeRewrite() == NKqp::TEvKqpSnapshot::TEvCreateSnapshotResponse::EventType) {
                    blockedSnapshot = ev.Release();
                    return true;
                }
                return previous ? previous(rt, ev) : false;
            });
            runtime.Send(new IEventHandle(NKqp::MakeKqpProxyID(runtime.GetNodeId()), sender,
                makeRequest().Release(), 0, 0, nullptr, NWilson::TTraceId::NewTraceId(15, 4095)));
            TDispatchOptions blocked;
            blocked.FinalEvents.emplace_back([&](IEventHandle&) { return bool(blockedSnapshot); });
            runtime.DispatchEvents(blocked);
            runtime.SetEventFilter(std::move(previous));
            UNIT_ASSERT(snapshotForwarded);
            runtime.Send(new IEventHandle(blockedSnapshot->Recipient, sender, new NGRpcService::TEvClientLost()));
            const auto cancelled = runtime.GrabEdgeEventRethrow<NKqp::TEvKqp::TEvQueryResponse>(sender);
            UNIT_ASSERT_VALUES_EQUAL(cancelled->Get()->Record.GetYdbStatus(), Ydb::StatusIds::CANCELLED);
            runtime.SimulateSleep(TDuration::Seconds(1));
            UNIT_ASSERT(uploader->BuildTraceTrees());
            AssertStatus(*uploader, "Acquire snapshot", NTraceProto::Status::STATUS_CODE_ERROR);
            const auto* snapshot = FindSpan(*uploader, "Acquire snapshot");
            const auto* query = FindSpan(*uploader, "Query session");
            UNIT_ASSERT_VALUES_EQUAL(FindAttribute(*snapshot, "ydb.status_code")->value().string_value(), "CANCELLED");
            UNIT_ASSERT(snapshot->end_time_unix_nano() <= query->end_time_unix_nano());

            ClearUploader(*uploader);
            runtime.Send(blockedSnapshot.Release());
            runtime.SimulateSleep(TDuration::Seconds(1));
            UNIT_ASSERT(uploader->Spans.empty());
            ExecRequest(runtime, sender, makeRequest());
            UNIT_ASSERT(uploader->BuildTraceTrees());
            UNIT_ASSERT_VALUES_EQUAL(uploader->Traces.size(), 1);
            AssertStatus(*uploader, "Acquire snapshot", NTraceProto::Status::STATUS_CODE_OK);
            AssertStatus(*uploader, "Query session", NTraceProto::Status::STATUS_CODE_OK);
        }
    }

    TString CheckClientLost(TTestActorRuntime& runtime, TActorId sender,
            TFakeWilsonUploader* uploader,
            bool tracing, ui32 requestNode) {
        ClearUploader(*uploader);

        runtime.Send(new IEventHandle(NKqp::MakeKqpProxyID(runtime.GetNodeId(0)), sender,
            new NKqp::TEvKqp::TEvCreateSessionRequest()));
        auto createSession = runtime.GrabEdgeEventRethrow<NKqp::TEvKqp::TEvCreateSessionResponse>(sender);
        UNIT_ASSERT_VALUES_EQUAL(createSession->Get()->Record.GetYdbStatus(), Ydb::StatusIds::SUCCESS);

        TAutoPtr<IEventHandle> blockedCompile;
        TActorId sessionActor;
        TTestActorRuntimeBase::TEventFilter previousFilter;
        auto filter = [&](TTestActorRuntimeBase& runtimeBase, TAutoPtr<IEventHandle>& ev) {
            if (!blockedCompile
                    && ev->GetTypeRewrite() == NKqp::TEvKqp::TEvCompileRequest::EventType) {
                sessionActor = ev->Sender;
                blockedCompile = ev.Release();
                return true;
            }
            return previousFilter ? previousFilter(runtimeBase, ev) : false;
        };
        previousFilter = runtime.SetEventFilter(filter);

        auto request = MakeSQLRequest("SELECT 1;", true);
        request->Record.MutableRequest()->SetSessionId(
            createSession->Get()->Record.GetResponse().GetSessionId());
        request->Record.MutableRequest()->SetKeepSession(true);
        NWilson::TTraceId traceId;
        if (tracing) {
            traceId = NWilson::TTraceId::NewTraceId(15, 4095);
        }
        runtime.Send(new IEventHandle(NKqp::MakeKqpProxyID(runtime.GetNodeId(requestNode)), sender,
            request.Release(), 0, 0, nullptr, std::move(traceId)));
        TDispatchOptions compileBlocked;
        compileBlocked.FinalEvents.emplace_back([&](IEventHandle&) { return bool(blockedCompile); });
        runtime.DispatchEvents(compileBlocked);
        runtime.SetEventFilter(std::move(previousFilter));

        runtime.Send(new IEventHandle(sessionActor, sender,
            new NGRpcService::TEvClientLost(tracing ? 42 : 0)));
        runtime.SimulateSleep(TDuration::Seconds(1));

        const auto cancelled = runtime.GrabEdgeEventRethrow<NKqp::TEvKqp::TEvQueryResponse>(sender);
        UNIT_ASSERT_VALUES_EQUAL(cancelled->Get()->Record.GetYdbStatus(), Ydb::StatusIds::CANCELLED);
        if (tracing) {
            UNIT_ASSERT(uploader->BuildTraceTrees());
            UNIT_ASSERT_VALUES_EQUAL(uploader->Traces.size(), 1u);
            AssertStatus(*uploader, "Query session", NTraceProto::Status::STATUS_CODE_ERROR);
            const auto* cancellation = FindSpan(*uploader, "Query cancellation handling");
            UNIT_ASSERT(cancellation);
            UNIT_ASSERT_VALUES_EQUAL(FindAttribute(*cancellation, "ydb.cancel.origin")->value().string_value(), "unknown");
            UNIT_ASSERT_VALUES_EQUAL(cancellation->events(0).name(), "cancellation handled");
            bool sourceSeen = false;
            bool mismatchSeen = false;
            for (const auto& attribute : cancellation->events(0).attributes()) {
                if (attribute.key() == "source_query_id") {
                    UNIT_ASSERT_VALUES_EQUAL(attribute.value().int_value(), 42);
                    sourceSeen = true;
                } else if (attribute.key() == "source_matches_current_query") {
                    UNIT_ASSERT(!attribute.value().bool_value());
                    mismatchSeen = true;
                }
            }
            UNIT_ASSERT(sourceSeen && mismatchSeen);
            const auto* cleanup = FindSpan(*uploader, "Session query cleanup");
            UNIT_ASSERT(cleanup);
            UNIT_ASSERT(FindAttribute(*cleanup, "ydb.cleanup.resources_finished")->value().bool_value());
            UNIT_ASSERT_VALUES_EQUAL(cleanup->events(cleanup->events_size() - 1).name(), "cleanup boundary reached");
        } else {
            UNIT_ASSERT(uploader->Spans.empty());
        }

        auto list = MakeHolder<NKqp::TEvKqp::TEvListSessionsRequest>();
        list->Record.SetFreeSpace(1000000);
        list->Record.AddColumns(1);
        list->Record.AddColumns(3);
        list->Record.AddColumns(4);
        runtime.Send(new IEventHandle(NKqp::MakeKqpProxyID(runtime.GetNodeId(0)), sender,
            list.Release()));
        const auto sessions = runtime.GrabEdgeEventRethrow<NKqp::TEvKqp::TEvListSessionsResponse>(sender);
        const TString sessionId = createSession->Get()->Record.GetResponse().GetSessionId();
        const auto found = std::ranges::find_if(sessions->Get()->Record.GetSessions(),
            [&](const auto& item) { return item.GetSessionId() == sessionId; });
        UNIT_ASSERT_C(found != sessions->Get()->Record.GetSessions().end(),
            sessions->Get()->Record.DebugString());
        UNIT_ASSERT_VALUES_EQUAL_C(found->GetState(), "IDLE", "cancelled query kept as active");
        UNIT_ASSERT_C(found->GetQuery().empty(), "cancelled query text remained attached to session");
        return sessionId;
    }

    Y_UNIT_TEST(ClientLostRestoresSessionIdleTimeout) {
        NKikimrConfig::TAppConfig config;
        config.MutableTableServiceConfig()->SetSessionIdleDurationSeconds(5);
        auto [runtime, server, sender] = CreateServer(2, std::move(config));
        Y_UNUSED(server);
        auto* uploader = RegisterUploader(runtime);
        for (const bool tracing : {false, true}) {
            for (const ui32 requestNode : {0u, 1u}) {
                const TString sessionId = CheckClientLost(runtime, sender, uploader, tracing, requestNode);
                runtime.SimulateSleep(TDuration::Seconds(10));

                auto list = MakeHolder<NKqp::TEvKqp::TEvListSessionsRequest>();
                list->Record.SetFreeSpace(1000000);
                list->Record.AddColumns(1);
                runtime.Send(new IEventHandle(NKqp::MakeKqpProxyID(runtime.GetNodeId(0)),
                    sender, list.Release()));
                const auto sessions = runtime.GrabEdgeEventRethrow<NKqp::TEvKqp::TEvListSessionsResponse>(sender);
                UNIT_ASSERT_C(std::ranges::none_of(sessions->Get()->Record.GetSessions(),
                    [&](const auto& item) { return item.GetSessionId() == sessionId; }),
                    "cancelled session survived its idle timeout: " << sessions->Get()->Record.DebugString());
            }
        }
    }

}
} // namespace NKikimr
