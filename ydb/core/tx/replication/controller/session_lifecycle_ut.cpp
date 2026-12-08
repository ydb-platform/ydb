#include "controller_impl.h"

#include <ydb/core/grpc_services/rpc_calls.h>
#include <ydb/core/testlib/tx_helpers.h>
#include <ydb/core/tx/replication/service/service.h>
#include <ydb/core/tx/scheme_cache/scheme_cache.h>
#include <ydb/core/tx/replication/ut_helpers/mock_service.h>
#include <ydb/core/tx/replication/ut_helpers/test_env.h>
#include <ydb/library/mkql_proto/protos/minikql.pb.h>
#include <ydb/library/testlib/helpers.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/string/printf.h>

#include <memory>

namespace NKikimr::NReplication::NController {

Y_UNIT_TEST_SUITE(SessionLifecycle) {
    using namespace NTestHelpers;

    // Exercise the real resolver and its sender/cookie checks while controlling
    // the external secret lookup and the order of delivery to the controller.
    class TSecretGate {
        TTestActorRuntime& Runtime;
        TTestActorRuntime::TEventObserverHolder Observer;

    public:
        bool Hold = false;
        TAutoPtr<IEventHandle> Pending;

        explicit TSecretGate(TTestActorRuntime& runtime)
            : Runtime(runtime)
            , Observer(runtime.AddObserver([this](IEventHandle::TPtr& ev) {
                if (!ev->HasEvent()) {
                    return;
                }

                if (ev->GetTypeRewrite() == TEvTxProxySchemeCache::EvNavigateKeySet) {
                    const auto* sender = Runtime.FindActor(ev->Sender);
                    if (!sender || sender->GetActivityType()
                        != NKikimrServices::TActivity::REPLICATION_CONTROLLER_SECRET_RESOLVER)
                    {
                        return;
                    }

                    auto request = ev->Get<TEvTxProxySchemeCache::TEvNavigateKeySet>()->Request;
                    request->ResultSet.front().Status = NSchemeCache::TSchemeCacheNavigate::EStatus::Ok;
                    request->ResultSet.front().SecurityObject = nullptr;
                    Runtime.Send(new IEventHandle(ev->Sender, ev->GetRecipientRewrite(),
                        new TEvTxProxySchemeCache::TEvNavigateKeySetResult(request)));
                    ev.Reset();
                } else if (const auto* original = dynamic_cast<TEvPrivate::TEvResolveSecretResult*>(ev->GetBase())) {
                    // Private event IDs are shared with unrelated actors, including Hive.
                    auto result = MakeHolder<TEvPrivate::TEvResolveSecretResult>(
                        original->ReplicationId, "root@builtin");
                    ev.Reset(new IEventHandle(ev->GetRecipientRewrite(), ev->Sender,
                        result.Release(), 0, ev->Cookie));
                    if (Hold) {
                        UNIT_ASSERT(!Pending);
                        Pending = std::move(ev);
                    }
                }
            }))
        {}

        void Release() {
            UNIT_ASSERT(Pending);
            Hold = false;
            Runtime.Send(Pending.Release());
        }
    };

    struct TSetup {
        TEnv<> Env;
        std::unique_ptr<TSecretGate> Secret;
        TActorId Edges[2];
        TActorId Controller;
        ui64 ControllerId = 0;
        TPathId PathId;
        TWorkerId Worker{0, 0, 0};
        TWorkerId OtherTableWorker{0, 0, 0};
        const bool Transfer;

<<<<<<< HEAD
<<<<<<< HEAD
        explicit TSetup(ui32 nodeCount = 2, bool secret = false, bool transfer = false)
=======
        explicit TSetup(ui32 nodeCount = 2, bool transfer = false, bool secret = false, bool global = false)
>>>>>>> e56b2735586 (feat replication : continue GLOBAL commit after a CDC topic partition split (#60923))
=======
        explicit TSetup(ui32 nodeCount = 2, bool transfer = false, bool secret = false, bool global = false,
                bool secondTable = false)
>>>>>>> 22caba2bf33 (feat replication : check worker set completeness for every table of a GLOBAL commit (#61467))
            : Env(true, ERuntimeMode::Simulated, nodeCount)
            , Transfer(transfer)
        {
            UNIT_ASSERT(nodeCount >= 1 && nodeCount <= 2);
            auto& runtime = Env.GetRuntime();
            runtime.SetLogPriority(NKikimrServices::REPLICATION_CONTROLLER, NLog::PRI_TRACE);
            if (secret) {
                Secret = std::make_unique<TSecretGate>(runtime);
            }

            for (ui32 node = 0; node < nodeCount; ++node) {
                Edges[node] = runtime.AllocateEdgeActor(node);
                runtime.RegisterService(MakeReplicationServiceId(runtime.GetNodeId(node)),
                    runtime.Register(CreateReplicationMockService(Edges[node]), node), node);
            }

            Env.RunCall([&] {
                NYdb::NTable::TTableClient client(Env.GetDriver(), NYdb::NTable::TClientSettings()
                    .DiscoveryEndpoint(Env.GetEndpoint())
                    .DiscoveryMode(NYdb::EDiscoveryMode::Async)
                    .Database(Env.GetDatabase()));
                const auto sessionResult = client.CreateSession().GetValueSync();
                UNIT_ASSERT_C(sessionResult.IsSuccess(), sessionResult.GetIssues().ToString());
                auto session = sessionResult.GetSession();

                if (Transfer) {
                    auto result = session.ExecuteSchemeQuery(R"(
                        CREATE TABLE `/Root/table` (Key Uint64, Value String, PRIMARY KEY (Key));
                    )").GetValueSync();
                    UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());

                    result = session.ExecuteSchemeQuery(R"(
                        CREATE TOPIC `/Root/topic`;
                    )").GetValueSync();
                    UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());

                    result = session.ExecuteSchemeQuery(Sprintf(R"(
                        CREATE TRANSFER `/Root/transfer`
                            FROM `/Root/topic` TO `/Root/table`
                            USING ($x) -> { RETURN <| Key:$x._offset, Value:$x._data |> }
                        WITH (CONNECTION_STRING = "grpc://%s/?database=/Root");
                    )", Env.GetEndpoint().c_str())).GetValueSync();
                    UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
                    return;
                }

                auto result = session.ExecuteSchemeQuery(R"(
                    CREATE TABLE `/Root/table` (key Uint32, PRIMARY KEY (key));
                )").GetValueSync();
                UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());

                if (secondTable) {
                    result = session.ExecuteSchemeQuery(R"(
                        CREATE TABLE `/Root/table2` (key Uint32, PRIMARY KEY (key));
                    )").GetValueSync();
                    UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
                }

                result = session.ExecuteSchemeQuery(Sprintf(R"(
                    CREATE ASYNC REPLICATION `replication` FOR
                        `/Root/table` AS `/Root/replica`%s
                    WITH (CONNECTION_STRING = "grpc://%s/?database=/Root"%s%s);
                )", secondTable ? ", `/Root/table2` AS `/Root/replica2`" : "", Env.GetEndpoint().c_str(),
                    secret ? ", TOKEN_SECRET_PATH = \"/Root/source-token\"" : "",
                    global ? ", CONSISTENCY_LEVEL = \"GLOBAL\", COMMIT_INTERVAL = Interval(\"PT10S\")" : "")).GetValueSync();
                UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            });

            PathId = Env.GetPathId(Transfer ? "/Root/transfer" : "/Root/replication");

            for (ui32 node = 0; node < nodeCount; ++node) {
                const auto handshake = runtime.GrabEdgeEvent<TEvService::TEvHandshake>(Edges[node]);
                UNIT_ASSERT(handshake);

                Controller = handshake->Sender;
                ControllerId = handshake->Get()->Record.GetController().GetTabletId();
            }

            // Start on node 0 only, so placement is deterministic.
            Status(0, false);
            const auto run = runtime.GrabEdgeEvent<TEvService::TEvRunWorker>(Edges[0]);
            UNIT_ASSERT(run);
            Worker = TWorkerId::Parse(run->Get()->Record.GetWorker());
            if (secondTable) {
                const auto secondRun = runtime.GrabEdgeEvent<TEvService::TEvRunWorker>(Edges[0]);
                UNIT_ASSERT(secondRun);
                OtherTableWorker = TWorkerId::Parse(secondRun->Get()->Record.GetWorker());
                UNIT_ASSERT_VALUES_UNEQUAL(OtherTableWorker.TargetId(), Worker.TargetId());
            }

            if (nodeCount > 1) {
                Status(1, false);
            }

            // Queue processing is driven explicitly below, without advancing timers.
            runtime.SetScheduledEventFilter([](TTestActorRuntimeBase& runtime,
                    TAutoPtr<IEventHandle>&, TDuration delay, TInstant& deadline) {
                deadline = runtime.GetCurrentTime() + delay;
                return false;
            });
        }

        void Reboot() {
            Env.SendAsync(ControllerId, new TEvents::TEvPoisonPill());
            const auto handshake = Env.GetRuntime().GrabEdgeEvent<TEvService::TEvHandshake>(Edges[0]);
            UNIT_ASSERT(handshake);
            Controller = handshake->Sender;
            Sync();
        }

        NKikimrReplication::TEvDescribeReplicationResult Describe() {
            auto request = MakeHolder<TEvController::TEvDescribeReplication>();
            PathId.ToProto(request->Record.MutablePathId());

            const auto response = Env.Send<TEvController::TEvDescribeReplicationResult>(Controller, std::move(request));
            UNIT_ASSERT_C(response->Get()->Record.GetStatus()
                == NKikimrReplication::TEvDescribeReplicationResult::SUCCESS,
                response->Get()->Record.ShortDebugString());
            return response->Get()->Record;
        }

        void Sync() {
            Describe();
        }

        void ReportLag(ui32 node, TDuration lag) {
            Env.GetRuntime().Send(new IEventHandle(Controller, Edges[node],
                new TEvService::TEvWorkerStatus(Worker, lag)));
            Sync();
        }

        void ExpectLagCounters(TDuration lag, ui64 unavailable) {
            const auto response = Env.Send<TEvTablet::TEvGetCountersResponse>(
                ControllerId, new TEvTablet::TEvGetCounters());
            THashMap<TString, ui64> counters;
            for (const auto& counter : response->Get()->Record.GetTabletCounters().GetAppCounters().GetSimpleCounters()) {
                counters.emplace(counter.GetName(), counter.GetValue());
            }

            UNIT_ASSERT(counters.contains("ReplicationController/DataLag"));
            UNIT_ASSERT_VALUES_EQUAL(counters.at("ReplicationController/DataLag"), lag.MilliSeconds());
            UNIT_ASSERT(counters.contains("ReplicationController/DataLagUnavailableReplications"));
            UNIT_ASSERT_VALUES_EQUAL(counters.at("ReplicationController/DataLagUnavailableReplications"), unavailable);
        }

        void ExpectLag(std::optional<TDuration> lag) {
            const auto desc = Describe();
            UNIT_ASSERT_VALUES_EQUAL(desc.TargetsSize(), 1);
            UNIT_ASSERT_VALUES_EQUAL(desc.GetTargets(0).HasLagMilliSeconds(), lag.has_value());
            UNIT_ASSERT(desc.GetState().HasStandBy());
            UNIT_ASSERT_VALUES_EQUAL(desc.GetState().GetStandBy().HasLagMilliSeconds(), lag.has_value());
            if (lag) {
                UNIT_ASSERT_VALUES_EQUAL(desc.GetTargets(0).GetLagMilliSeconds(), lag->MilliSeconds());
                UNIT_ASSERT_VALUES_EQUAL(desc.GetState().GetStandBy().GetLagMilliSeconds(), lag->MilliSeconds());
            }

            ExpectLagCounters(lag.value_or(TDuration::Zero()), lag ? 0 : 1);
        }

        void Status(ui32 node, bool hasWorker = true) {
            auto status = MakeHolder<TEvService::TEvStatus>();
            if (hasWorker) {
                Worker.Serialize(*status->Record.AddWorkers());
            }

            Env.GetRuntime().Send(new IEventHandle(Controller, Edges[node], status.Release()));
            Sync();
        }

        void ProcessQueues(bool syncService = false) {
            Env.SendAsync(Controller, new TEvPrivate::TEvProcessQueues());
            Sync();
            if (syncService) {
                // Drain the service mailbox before asserting that no run was sent.
                Env.GetRuntime().Send(new IEventHandle(MakeReplicationServiceId(Edges[0].NodeId()),
                    Env.GetSender(), new TEvService::TEvHandshake(0, 0)), 0, true);
                UNIT_ASSERT(Env.GetRuntime().GrabEdgeEvent<TEvService::TEvHandshake>(Edges[0]));
            }
        }

        void Disconnect(ui32 node) {
            Env.SendAsync(Controller, new TEvInterconnect::TEvNodeDisconnected(Edges[node].NodeId()));
            Sync();
        }

        void ExpectStop(ui32 node) {
            const auto stop = Env.GetRuntime().GrabEdgeEvent<TEvService::TEvStopWorker>(Edges[node]);
            UNIT_ASSERT_VALUES_EQUAL(TWorkerId::Parse(stop->Get()->Record.GetWorker()), Worker);
        }

        void ExpectRun(ui32 node) {
            const auto run = Env.GetRuntime().GrabEdgeEvent<TEvService::TEvRunWorker>(Edges[node]);
            UNIT_ASSERT_VALUES_EQUAL(TWorkerId::Parse(run->Get()->Record.GetWorker()), Worker);
        }

        void AlterState(const TString& state) {
            Env.RunCall([&] {
                NYdb::NTable::TTableClient client(Env.GetDriver(), NYdb::NTable::TClientSettings()
                    .DiscoveryEndpoint(Env.GetEndpoint())
                    .DiscoveryMode(NYdb::EDiscoveryMode::Async)
                    .Database(Env.GetDatabase()));
                const auto sessionResult = client.CreateSession().GetValueSync();
                UNIT_ASSERT_C(sessionResult.IsSuccess(), sessionResult.GetIssues().ToString());
                auto session = sessionResult.GetSession();
                const auto result = session.ExecuteSchemeQuery(Sprintf(R"(
                    ALTER %s SET (STATE = "%s");
                )", Transfer ? "TRANSFER `/Root/transfer`" : "ASYNC REPLICATION `/Root/replication`",
                    state.c_str())).GetValueSync();
                UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
            });
        }

        bool HasWorkerRow() {
            NKikimrMiniKQL::TResult result;
            const auto query = Sprintf(R"((
                (let key '('('ReplicationId (Uint64 '%lu)) '('TargetId (Uint64 '%lu)) '('WorkerId (Uint64 '%lu))))
                (return (AsList (SetResult 'Worker (SelectRow 'Workers key '('WorkerId)))))
            ))", Worker.ReplicationId(), Worker.TargetId(), Worker.WorkerId());
            UNIT_ASSERT_VALUES_EQUAL(LocalQuery(Env.GetRuntime(), ControllerId, query, result), NKikimrProto::OK);
            return result.GetValue().GetStruct(0).GetOptional().HasOptional();
        }

        TString Monitoring(const TVector<std::pair<TString, TString>>& parameters = {}) {
            NActorsProto::TRemoteHttpInfo request;
            request.SetMethod(HTTP_METHOD_GET);
            request.SetPath("/app");
            for (const auto& [key, value] : parameters) {
                auto* parameter = request.AddQueryParams();
                parameter->SetKey(key);
                parameter->SetValue(value);
            }
            return Env.Send<NMon::TEvRemoteHttpInfoRes>(Controller,
                new NMon::TEvRemoteHttpInfo(std::move(request)))->Get()->Html;
        }
    };

    Y_UNIT_TEST(LagUnavailableAfterStopWhileWaitingInBootQueue) {
        TSetup s(1);
        auto& runtime = s.Env.GetRuntime();
        s.ExpectLag(std::nullopt);
        s.ReportLag(0, TDuration::Seconds(5));
        s.ExpectLag(TDuration::Seconds(5));
        runtime.Send(new IEventHandle(s.Controller, s.Edges[0],
            new TEvService::TEvWorkerStatus(s.Worker, NKikimrReplication::TEvWorkerStatus::STATUS_STOPPED)));
        s.Sync();
        s.ExpectLag(std::nullopt);

        s.ProcessQueues();
        s.ExpectRun(0);
        s.ExpectLag(std::nullopt); // Starting alone cannot revive the previous sample.
        s.ReportLag(0, TDuration::Seconds(1));
        s.ExpectLag(TDuration::Seconds(1));
    }

    Y_UNIT_TEST(LagCountersAggregateReplicationsAndTrackRemoval) {
        TSetup s(1);
        auto& runtime = s.Env.GetRuntime();
        s.ReportLag(0, TDuration::Seconds(5));

        // SchemeShard normally allocates separate tablets. Create another
        // replication directly to exercise the controller's shared counters.
        const TPathId otherPath(s.PathId.OwnerId, s.PathId.LocalPathId + 1);
        auto create = MakeHolder<TEvController::TEvCreateReplication>();
        otherPath.ToProto(create->Record.MutablePathId());
        create->Record.SetDatabase("/Root");
        auto* config = create->Record.MutableConfig();
        config->MutableSrcConnectionParams()->SetEndpoint(s.Env.GetEndpoint());
        config->MutableSrcConnectionParams()->SetDatabase("/Root");
        config->MutableSrcConnectionParams()->MutableOAuthToken()->SetToken("");
        config->MutableConsistencySettings()->MutableRow();
        auto* target = config->MutableSpecific()->AddTargets();
        target->SetSrcPath("/Root/table");
        target->SetDstPath("/Root/other_replica");
        const auto created = s.Env.Send<TEvController::TEvCreateReplicationResult>(s.Controller, std::move(create));
        UNIT_ASSERT_C(created->Get()->Record.GetStatus() == NKikimrReplication::TEvCreateReplicationResult::SUCCESS,
            created->Get()->Record.ShortDebugString());
        s.ExpectLagCounters(TDuration::Seconds(5), 1);

        const auto run = runtime.GrabEdgeEvent<TEvService::TEvRunWorker>(s.Edges[0]);
        const auto otherWorker = TWorkerId::Parse(run->Get()->Record.GetWorker());
        UNIT_ASSERT(otherWorker.ReplicationId() != s.Worker.ReplicationId());
        const auto report = [&](TDuration lag) {
            runtime.Send(new IEventHandle(s.Controller, s.Edges[0],
                new TEvService::TEvWorkerStatus(otherWorker, lag)));
            s.Sync();
        };
        report(TDuration::Seconds(2));
        s.ExpectLagCounters(TDuration::Seconds(5), 0);
        report(TDuration::Seconds(9));
        s.ReportLag(0, TDuration::Seconds(1));
        s.ExpectLagCounters(TDuration::Seconds(9), 0);
        report(TDuration::Seconds(1)); // Equal lag values still represent two replications.
        s.ExpectLagCounters(TDuration::Seconds(1), 0);

        runtime.Send(new IEventHandle(s.Controller, s.Edges[0],
            new TEvService::TEvWorkerStatus(otherWorker, NKikimrReplication::TEvWorkerStatus::STATUS_STOPPED)));
        s.Sync();
        s.ExpectLagCounters(TDuration::Seconds(1), 1);
        s.ProcessQueues();
        const auto restarted = runtime.GrabEdgeEvent<TEvService::TEvRunWorker>(s.Edges[0]);
        UNIT_ASSERT_VALUES_EQUAL(TWorkerId::Parse(restarted->Get()->Record.GetWorker()), otherWorker);
        report(TDuration::Seconds(9));
        s.ExpectLagCounters(TDuration::Seconds(9), 0);

        auto drop = MakeHolder<TEvController::TEvDropReplication>();
        otherPath.ToProto(drop->Record.MutablePathId());
        s.Env.SendAsync(s.Controller, std::move(drop));
        s.Sync();
        s.ProcessQueues();
        const auto stop = runtime.GrabEdgeEvent<TEvService::TEvStopWorker>(s.Edges[0]);
        UNIT_ASSERT_VALUES_EQUAL(TWorkerId::Parse(stop->Get()->Record.GetWorker()), otherWorker);
        s.ExpectLagCounters(TDuration::Seconds(1), 1);
        runtime.Send(new IEventHandle(s.Controller, s.Edges[0],
            new TEvService::TEvWorkerStatus(otherWorker, NKikimrReplication::TEvWorkerStatus::STATUS_STOPPED)));
        const auto dropped = runtime.GrabEdgeEvent<TEvController::TEvDropReplicationResult>(s.Env.GetSender());
        UNIT_ASSERT_C(dropped->Get()->Record.GetStatus() == NKikimrReplication::TEvDropReplicationResult::SUCCESS,
            dropped->Get()->Record.ShortDebugString());
        s.ExpectLagCounters(TDuration::Seconds(1), 0);

        auto dropLast = MakeHolder<TEvController::TEvDropReplication>();
        s.PathId.ToProto(dropLast->Record.MutablePathId());
        s.Env.SendAsync(s.Controller, std::move(dropLast));
        s.ProcessQueues();
        s.ExpectStop(0);
        s.ExpectLagCounters(TDuration::Zero(), 1);
        runtime.Send(new IEventHandle(s.Controller, s.Edges[0],
            new TEvService::TEvWorkerStatus(s.Worker, NKikimrReplication::TEvWorkerStatus::STATUS_STOPPED)));
        const auto lastDropped = runtime.GrabEdgeEvent<TEvController::TEvDropReplicationResult>(s.Env.GetSender());
        UNIT_ASSERT_C(lastDropped->Get()->Record.GetStatus() == NKikimrReplication::TEvDropReplicationResult::SUCCESS,
            lastDropped->Get()->Record.ShortDebugString());
        s.ExpectLagCounters(TDuration::Zero(), 0);
    }

    Y_UNIT_TEST(LagCountersUnavailableAfterControllerRestart) {
        TSetup s(1);
        s.ReportLag(0, TDuration::Seconds(5));
        s.ExpectLag(TDuration::Seconds(5));
        s.Reboot();
        s.ExpectLag(std::nullopt);
        s.Status(0);
        s.ExpectLag(std::nullopt);
        s.ReportLag(0, TDuration::Seconds(1));
        s.ExpectLag(TDuration::Seconds(1));
    }

    Y_UNIT_TEST(LagCannotBeRestoredByReportAfterWorkerError) {
        TSetup s(1);
        auto& runtime = s.Env.GetRuntime();
        s.ReportLag(0, TDuration::Seconds(5));
        runtime.Send(new IEventHandle(s.Controller, s.Edges[0],
            new TEvService::TEvWorkerStatus(s.Worker, NKikimrReplication::TEvWorkerStatus::STATUS_STOPPED,
                NKikimrReplication::TEvWorkerStatus::REASON_ERROR, "reader failed")));
        s.Sync();
        s.ReportLag(0, TDuration::Zero());
        const auto desc = s.Describe();
        UNIT_ASSERT(desc.GetState().HasError());
        UNIT_ASSERT_VALUES_EQUAL(desc.TargetsSize(), 1);
        UNIT_ASSERT(!desc.GetTargets(0).HasLagMilliSeconds());
        s.ExpectLagCounters(TDuration::Zero(), 1);
    }

    Y_UNIT_TEST(LagStaysUnavailableWhileBootQueueHasNoReadySession) {
        TSetup s(1);
        s.ReportLag(0, TDuration::Seconds(5));
        s.Disconnect(0);
        s.ProcessQueues();
        s.ExpectLag(std::nullopt);
        // The mock service does not reply to the restored handshake. Queue
        // processing keeps retrying, but cannot attach the worker for 70 seconds.
        s.Env.GetRuntime().SimulateSleep(TDuration::Seconds(70));
        s.ExpectLag(std::nullopt);
        s.Status(0, false);
        s.ProcessQueues();
        s.ExpectRun(0);
        s.ExpectLag(std::nullopt);
        s.ReportLag(0, TDuration::Zero());
        s.ExpectLag(TDuration::Zero());
    }

    Y_UNIT_TEST(LagCannotBeRestoredByReportWhileStopping) {
        TSetup s(1);
        s.ReportLag(0, TDuration::Seconds(5));
        s.Env.SendAsync(s.Controller, new TEvPrivate::TEvRemoveWorker(
            s.Worker.ReplicationId(), s.Worker.TargetId(), s.Worker.WorkerId()));
        s.Sync();
        s.ProcessQueues();
        s.ExpectStop(0);
        s.ExpectLag(std::nullopt);
        s.ReportLag(0, TDuration::Zero());
        s.Status(0); // Same-owner status does not undo a pending stop.
        s.ReportLag(0, TDuration::Zero());
        s.ExpectLag(std::nullopt);
    }

    Y_UNIT_TEST(LagUnavailableAfterSessionLossAndReattachment) {
        TSetup s(2);
        s.ReportLag(0, TDuration::Seconds(5));
        s.Disconnect(0);
        s.ExpectLag(std::nullopt);
        // Adopt the worker on another service without processing BootQueue.
        s.Status(1);
        s.ExpectLag(std::nullopt);
        s.ReportLag(0, TDuration::Seconds(9));
        s.ExpectLag(std::nullopt);
        s.ReportLag(1, TDuration::Seconds(2));
        s.ExpectLag(TDuration::Seconds(2));
        s.Status(1); // Repeating status for the current owner preserves freshness.
        s.ExpectLag(TDuration::Seconds(2));
    }

    Y_UNIT_TEST(LagRejectsFormerSessionReportsAndStops) {
        TSetup s(2);
        auto& runtime = s.Env.GetRuntime();
        s.ReportLag(0, TDuration::Seconds(5));
        s.Status(1); // Ownership moves while the former service session still exists.
        s.ExpectLag(std::nullopt);
        s.ReportLag(0, TDuration::Seconds(9));
        s.ExpectLag(std::nullopt);
        s.ReportLag(1, TDuration::Seconds(2));
        s.ProcessQueues();
        s.ExpectStop(0); // Stopping the former copy cannot invalidate the current owner.
        s.ExpectLag(TDuration::Seconds(2));
        runtime.Send(new IEventHandle(s.Controller, s.Edges[0],
            new TEvService::TEvWorkerStatus(s.Worker, NKikimrReplication::TEvWorkerStatus::STATUS_STOPPED)));
        s.Sync();
        s.ExpectLag(TDuration::Seconds(2));
    }

    Y_UNIT_TEST(LagExpiresWithoutReportsOrQueueProgress) {
        TSetup s(1);
        auto& runtime = s.Env.GetRuntime();
        ui32 expirations = 0;
        auto observer = runtime.AddObserver([&](IEventHandle::TPtr& ev) {
            if (ev->GetTypeRewrite() == TEvPrivate::EvProcessQueues) {
                ev.Reset();
            } else if (ev->GetTypeRewrite() == TEvPrivate::EvExpireWorkerLag) {
                ++expirations;
            }
        });
        s.ReportLag(0, TDuration::Seconds(5));
        runtime.SimulateSleep(TDuration::Seconds(59));
        s.ExpectLag(TDuration::Seconds(5));
        runtime.SimulateSleep(TDuration::Seconds(2));
        // These are real scheduled expiry events, not manually delivered checks.
        UNIT_ASSERT_GT(expirations, 0);
        s.ExpectLag(std::nullopt);
        s.ReportLag(0, TDuration::Seconds(3));
        s.ExpectLag(TDuration::Seconds(3));
    }

    Y_UNIT_TEST(LagPeriodicIdleReportsRemainAvailable) {
        TSetup s(1);
        auto& runtime = s.Env.GetRuntime();
        s.ReportLag(0, TDuration::Zero());
        // No topic records are produced. The slowest healthy report interval is 14s.
        for (ui32 i = 0; i < 7; ++i) {
            runtime.SimulateSleep(TDuration::Seconds(14));
            s.ExpectLag(TDuration::Zero());
            s.ReportLag(0, TDuration::Zero());
        }
    }

    Y_UNIT_TEST(LagMissingValueAndAckDoNotRefreshReport) {
        TSetup s(1);
        auto& runtime = s.Env.GetRuntime();
        s.ReportLag(0, TDuration::Seconds(5));
        runtime.SimulateSleep(TDuration::Seconds(50));
        auto info = MakeHolder<TEvService::TEvWorkerStatus>(s.Worker, TDuration::Zero());
        info->Record.ClearLagMilliSeconds();
        runtime.Send(new IEventHandle(s.Controller, s.Edges[0], info.Release()));
        runtime.Send(new IEventHandle(s.Controller, s.Edges[0],
            new TEvService::TEvWorkerStatus(s.Worker, NKikimrReplication::TEvWorkerStatus::STATUS_RUNNING)));
        auto stats = MakeHolder<TEvService::TEvWorkerStatus>(s.Worker, TDuration::Zero());
        stats->Record.SetReason(NKikimrReplication::TEvWorkerStatus::REASON_STATS);
        runtime.Send(new IEventHandle(s.Controller, s.Edges[0], stats.Release()));
        s.Sync();
        s.ExpectLag(TDuration::Seconds(5));
        runtime.SimulateSleep(TDuration::Seconds(11));
        s.ExpectLag(std::nullopt);
    }

    class TLagExpiryProbe {
        TTestActorRuntime& Runtime;
        TTestActorRuntime::TScheduledEventFilter PreviousFilter;
        TTestActorRuntime::TEventObserverHolder Observer;

    public:
        ui32 Scheduled = 0;
        ui32 Delivered = 0;

        explicit TLagExpiryProbe(TTestActorRuntime& runtime, const TActorId& controller)
            : Runtime(runtime)
            , PreviousFilter(runtime.SetScheduledEventFilter([this, controller](TTestActorRuntimeBase& runtime,
                    TAutoPtr<IEventHandle>& ev, TDuration delay, TInstant& deadline) {
                deadline = runtime.GetCurrentTime() + delay;
                if (ev->GetRecipientRewrite() == controller && ev->GetTypeRewrite() == TEvPrivate::EvExpireWorkerLag) {
                    ++Scheduled;
                }
                return false;
            }))
            , Observer(runtime.AddObserver<TEvPrivate::TEvExpireWorkerLag>(
                [this, controller](TEvPrivate::TEvExpireWorkerLag::TPtr& ev) {
                    if (ev->GetRecipientRewrite() == controller) {
                        ++Delivered;
                    }
                }))
        {}

        ~TLagExpiryProbe() {
            Runtime.SetScheduledEventFilter(PreviousFilter);
        }
    };

    Y_UNIT_TEST(LagRefreshKeepsEarlierWakeupAndReschedulesAtNewDeadline) {
        TSetup s(1);
        auto& runtime = s.Env.GetRuntime();
        TLagExpiryProbe probe(runtime, s.Controller);
        s.ReportLag(0, TDuration::Seconds(5));
        runtime.SimulateSleep(TDuration::Seconds(30));
        for (ui32 i = 0; i < 10; ++i) {
            s.ReportLag(0, TDuration::Zero());
        }
        UNIT_ASSERT_VALUES_EQUAL(probe.Scheduled, 1);

        runtime.SimulateSleep(TDuration::Seconds(31));
        s.ExpectLag(TDuration::Zero());
        UNIT_ASSERT_VALUES_EQUAL(probe.Delivered, 1);
        UNIT_ASSERT_VALUES_EQUAL(probe.Scheduled, 2);
        runtime.SimulateSleep(TDuration::Seconds(28));
        s.ExpectLag(TDuration::Zero());
        runtime.SimulateSleep(TDuration::Seconds(2));
        s.ExpectLag(std::nullopt);
        UNIT_ASSERT_VALUES_EQUAL(probe.Delivered, 2);
        runtime.SimulateSleep(TDuration::Seconds(60));
        UNIT_ASSERT_VALUES_EQUAL(probe.Scheduled, 2);
        UNIT_ASSERT_VALUES_EQUAL(probe.Delivered, 2);
    }

    Y_UNIT_TEST(LagRemovalAndReuseKeepOnePendingWakeup) {
        TSetup s(1);
        auto& runtime = s.Env.GetRuntime();
        TLagExpiryProbe probe(runtime, s.Controller);
        s.ReportLag(0, TDuration::Seconds(5));
        runtime.SimulateSleep(TDuration::Seconds(20));
        s.Env.SendAsync(s.Controller, new TEvPrivate::TEvRemoveWorker(
            s.Worker.ReplicationId(), s.Worker.TargetId(), s.Worker.WorkerId()));
        s.Sync();
        s.ProcessQueues();
        s.ExpectStop(0);
        runtime.Send(new IEventHandle(s.Controller, s.Edges[0],
            new TEvService::TEvWorkerStatus(s.Worker, NKikimrReplication::TEvWorkerStatus::STATUS_STOPPED)));
        s.Sync();
        UNIT_ASSERT(!s.HasWorkerRow());

        // Removal emptied the expiry queue, but its timer is still pending.
        // Re-adopting the same identity must replace every old aggregation entry.
        s.Status(0);
        s.ReportLag(0, TDuration::Zero());
        UNIT_ASSERT_VALUES_EQUAL(probe.Scheduled, 1);
        runtime.SimulateSleep(TDuration::Seconds(41));
        s.ExpectLag(TDuration::Zero());
        UNIT_ASSERT_VALUES_EQUAL(probe.Delivered, 1);
        UNIT_ASSERT_VALUES_EQUAL(probe.Scheduled, 2);
        runtime.SimulateSleep(TDuration::Seconds(20));
        s.ExpectLag(std::nullopt);
        UNIT_ASSERT_VALUES_EQUAL(probe.Delivered, 2);
    }

    Y_UNIT_TEST(LagEqualDeadlinesExpireInBoundedMailboxBatches) {
        TSetup s(1);
        auto& runtime = s.Env.GetRuntime();
        TLagExpiryProbe probe(runtime, s.Controller);
        constexpr ui32 WorkerCount = 251;
        TVector<TWorkerId> workers;
        auto status = MakeHolder<TEvService::TEvStatus>();
        for (ui32 i = 0; i < WorkerCount; ++i) {
            workers.emplace_back(s.Worker.ReplicationId(), s.Worker.TargetId(), s.Worker.WorkerId() + i);
            workers.back().Serialize(*status->Record.AddWorkers());
        }
        runtime.Send(new IEventHandle(s.Controller, s.Edges[0], status.Release()));
        s.Sync();
        const auto reportedAt = runtime.GetCurrentMonotonicTime();
        for (const auto& worker : workers) {
            runtime.Send(new IEventHandle(s.Controller, s.Edges[0],
                new TEvService::TEvWorkerStatus(worker, TDuration::Zero())));
        }
        s.Sync();
        UNIT_ASSERT_VALUES_EQUAL(runtime.GetCurrentMonotonicTime(), reportedAt);
        s.ExpectLag(TDuration::Zero());
        UNIT_ASSERT_VALUES_EQUAL(probe.Scheduled, 1);

        const auto edge = runtime.AllocateEdgeActor();
        ui32 batches = 0;
        bool describeBetweenBatches = false;
        auto observer = runtime.AddObserver([&](IEventHandle::TPtr& ev) {
            if (ev->GetRecipientRewrite() == s.Controller && ev->GetTypeRewrite() == TEvPrivate::EvExpireWorkerLag) {
                if (++batches == 1) {
                    auto request = MakeHolder<TEvController::TEvDescribeReplication>();
                    s.PathId.ToProto(request->Record.MutablePathId());
                    runtime.Send(new IEventHandle(s.Controller, edge, request.Release()), 0, true);
                }
            } else if (ev->GetTypeRewrite() == TEvController::EvDescribeReplication && ev->Sender == edge) {
                describeBetweenBatches = batches == 1;
            }
        });
        runtime.SimulateSleep(TDuration::Seconds(61));
        s.ExpectLag(std::nullopt);
        UNIT_ASSERT_C(describeBetweenBatches, "expiry continuation did not yield the mailbox");
        UNIT_ASSERT_VALUES_EQUAL(batches, 3); // 100, 100, 51 workers.
        UNIT_ASSERT_VALUES_EQUAL(probe.Delivered, 3);
        UNIT_ASSERT_VALUES_EQUAL(probe.Scheduled, 1); // Continuations are sent, not timed.
        runtime.SimulateSleep(TDuration::Seconds(60));
        UNIT_ASSERT_VALUES_EQUAL(probe.Delivered, 3);
        UNIT_ASSERT_VALUES_EQUAL(probe.Scheduled, 1);
    }

    void RecoverWithSecret(bool adopt, bool secretFirst, bool disconnect, bool readSource = false) {
        TSetup s(1, true);
        auto& runtime = s.Env.GetRuntime();
        UNIT_ASSERT(s.Secret);
        s.Secret->Hold = true;

        // Recovery must succeed independently of the registrar. In particular,
        // it cannot replace an adopted worker's stale command with a fresh one.
        TVector<TEvService::TEvRunWorker::TPtr> registrations;
        ui32 runs = 0;
        auto observer = runtime.AddObserver<TEvService::TEvRunWorker>([&](TEvService::TEvRunWorker::TPtr& ev) {
            if (ev->Get()->Record.HasController() && ev->GetRecipientRewrite() != s.Edges[0]) {
                ++runs;
            } else if (ev->GetRecipientRewrite() == s.Controller) {
                registrations.push_back(std::move(ev));
            }
        });

        if (adopt) {
            // An older controller may not have persisted service workers. Make
            // adoption the only way to reconstruct this worker after recovery.
            NKikimrMiniKQL::TResult result;
            const auto query = Sprintf(R"((
                (let key '('('ReplicationId (Uint64 '%lu)) '('TargetId (Uint64 '%lu)) '('WorkerId (Uint64 '%lu))))
                (return (AsList (EraseRow 'Workers key)))
            ))", s.Worker.ReplicationId(), s.Worker.TargetId(), s.Worker.WorkerId());
            UNIT_ASSERT_VALUES_EQUAL(LocalQuery(runtime, s.ControllerId, query, result), NKikimrProto::OK);
            UNIT_ASSERT(!s.HasWorkerRow());
        }

        s.Reboot();
        runtime.WaitFor("held secret result", [&] { return bool(s.Secret->Pending); }, TDuration::Seconds(30));
        if (secretFirst) {
            s.Secret->Release();
            s.Sync();
        }
        s.Status(0, adopt);

        s.ProcessQueues(true);
        UNIT_ASSERT_VALUES_EQUAL_C(runs, 0, "persisted worker booted before the recovery grace period");

        // Explicitly expire the startup grace period. Existing workers remain
        // adopted, while missing persisted workers become eligible for boot.
        s.Env.SendAsync(s.Controller, new TEvPrivate::TEvBootPersistedWorkers());
        s.Sync();
        s.ProcessQueues(true);
        UNIT_ASSERT_VALUES_EQUAL(runs, !adopt && secretFirst ? 1 : 0);

        // Reproduce the incident's stale-cache ordering on disconnect; the
        // STOPPED case below also covers a restart requested while unresolved.
        const bool resolveBeforeRestart = !secretFirst && adopt && disconnect;
        if (resolveBeforeRestart) {
            s.Secret->Release();
            s.Sync();
            s.ProcessQueues(true);
            UNIT_ASSERT_VALUES_EQUAL(runs, 0);
        }

        if (adopt) {
            if (disconnect) {
                s.Disconnect(0);
                s.Env.SendAsync(s.Controller, new TEvPrivate::TEvRestoreSession(s.Edges[0].NodeId()));
                s.Sync();
                UNIT_ASSERT(runtime.GrabEdgeEvent<TEvService::TEvHandshake>(s.Edges[0]));
                s.Status(0, false);
            } else {
                runtime.Send(new IEventHandle(s.Controller, s.Edges[0],
                    new TEvService::TEvWorkerStatus(s.Worker, NKikimrReplication::TEvWorkerStatus::STATUS_STOPPED)));
                s.Sync();
            }
        }
        s.ProcessQueues(true);
        if (!secretFirst && !resolveBeforeRestart) {
            UNIT_ASSERT_VALUES_EQUAL_C(runs, 0, "worker booted before the secret resolved");
            s.Secret->Release();
            s.Sync();
            s.ProcessQueues(true);
        }

        auto run = runtime.GrabEdgeEvent<TEvService::TEvRunWorker>(s.Edges[0]);
        UNIT_ASSERT(run);
        UNIT_ASSERT_VALUES_EQUAL(TWorkerId::Parse(run->Get()->Record.GetWorker()), s.Worker);
        UNIT_ASSERT_VALUES_EQUAL(run->Get()->Record.GetCommand().GetRemoteTopicReader()
            .GetConnectionParams().GetOAuthToken().GetToken(), "root@builtin");
        UNIT_ASSERT_VALUES_EQUAL(runs, 1);

        if (readSource) {
            // Run the recovered command through the real service and SDK reader,
            // verifying the token on the source RPC as well as row delivery.
            ui32 authenticatedReads = 0;
            ui32 finishedReads = 0;
            auto readObserver = runtime.AddObserver<NGRpcService::TEvStreamTopicReadRequest>(
                [&](NGRpcService::TEvStreamTopicReadRequest::TPtr& ev) {
                    UNIT_ASSERT_VALUES_EQUAL(ev->Get()->GetYdbToken().GetOrElse(""), "root@builtin");
                    ev->Get()->SetAuditLogHook([&](auto, const auto&) { ++finishedReads; });
                    ++authenticatedReads;
                });
            const auto controller = run->Get()->Record.GetController();
            const auto service = runtime.Register(CreateReplicationService());
            runtime.Send(new IEventHandle(service, s.Controller, new TEvService::TEvHandshake(
                s.ControllerId, controller.GetGeneration())), 0, true);
            runtime.Send(run->Forward(service), 0, true);

            s.Env.RunCall([&] {
                NYdb::NTable::TTableClient client(s.Env.GetDriver());
                auto session = client.CreateSession().GetValueSync().GetSession();
                auto result = session.ExecuteDataQuery("UPSERT INTO `/Root/table` (key) VALUES (42u)",
                    NYdb::NTable::TTxControl::BeginTx().CommitTx()).GetValueSync();
                UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());

                for (const auto deadline = TInstant::Now() + TDuration::Seconds(30); TInstant::Now() < deadline;) {
                    result = session.ExecuteDataQuery("SELECT key FROM `/Root/replica` WHERE key = 42u",
                        NYdb::NTable::TTxControl::BeginTx().CommitTx()).GetValueSync();
                    UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
                    if (result.GetResultSet(0).RowsCount()) {
                        return;
                    }
                    Sleep(TDuration::MilliSeconds(50));
                }
                UNIT_FAIL("recovered worker did not consume the source row");
            });
            UNIT_ASSERT_GT(authenticatedReads, 0);

            // Close the live SDK stream while its source GRpc server is alive.
            auto stop = MakeHolder<TEvService::TEvStopWorker>();
            stop->Record.MutableController()->CopyFrom(controller);
            s.Worker.Serialize(*stop->Record.MutableWorker());
            runtime.Send(new IEventHandle(service, s.Controller, stop.Release()), 0, true);
            runtime.WaitFor("source read stream closed", [&] { return finishedReads > 0; }, TDuration::Seconds(30));
            runtime.Send(new IEventHandle(service, s.Controller, new TEvents::TEvPoison()), 0, true);
            runtime.WaitFor("replication service stopped", [&] { return !runtime.FindActor(service); }, TDuration::Seconds(30));
        }
    }

    Y_UNIT_TEST_TWIN(AdoptedWorkerWaitsForSecretAfterStop, SecretFirst) {
        RecoverWithSecret(true, SecretFirst, false);
    }

    Y_UNIT_TEST_TWIN(AdoptedWorkerWaitsForSecretAfterDisconnect, SecretFirst) {
        RecoverWithSecret(true, SecretFirst, true);
    }

    Y_UNIT_TEST_TWIN(PersistedWorkerWaitsForSecret, SecretFirst) {
        RecoverWithSecret(false, SecretFirst, false);
    }

    Y_UNIT_TEST(ChildWorkerWaitsForSecretAfterDataEnd) {
        TSetup s(1, true);
        auto& runtime = s.Env.GetRuntime();
        s.Secret->Hold = true;
        s.Reboot();
        runtime.WaitFor("held secret result", [&] { return bool(s.Secret->Pending); }, TDuration::Seconds(30));
        s.Status(0);

        ui32 runs = 0;
        auto observer = runtime.AddObserver<TEvService::TEvRunWorker>([&](TEvService::TEvRunWorker::TPtr& ev) {
            if (ev->Get()->Record.HasController() && ev->GetRecipientRewrite() != s.Edges[0]) {
                ++runs;
            }
        });
        const TWorkerId child(s.Worker.ReplicationId(), s.Worker.TargetId(), s.Worker.WorkerId() + 1);
        auto dataEnd = MakeHolder<TEvService::TEvWorkerDataEnd>();
        s.Worker.Serialize(*dataEnd->Record.MutableWorker());
        dataEnd->Record.AddChildPartitionsIds(child.WorkerId());
        runtime.Send(new IEventHandle(s.Controller, s.Edges[0], dataEnd.Release()));
        s.Sync();
        s.ProcessQueues(true);
        UNIT_ASSERT_VALUES_EQUAL_C(runs, 0, "child worker booted before the secret resolved");

        s.Secret->Release();
        s.Sync();
        s.ProcessQueues(true);
        const auto run = runtime.GrabEdgeEvent<TEvService::TEvRunWorker>(s.Edges[0]);
        UNIT_ASSERT_VALUES_EQUAL(TWorkerId::Parse(run->Get()->Record.GetWorker()), child);
        UNIT_ASSERT_VALUES_EQUAL(run->Get()->Record.GetCommand().GetRemoteTopicReader()
            .GetConnectionParams().GetOAuthToken().GetToken(), "root@builtin");
        UNIT_ASSERT_VALUES_EQUAL(runs, 1);
    }

    TWorkerId EndWorkerWithChild(TSetup& s) {
        auto& runtime = s.Env.GetRuntime();
        const TWorkerId child(s.Worker.ReplicationId(), s.Worker.TargetId(), s.Worker.WorkerId() + 1);

        auto dataEnd = MakeHolder<TEvService::TEvWorkerDataEnd>();
        s.Worker.Serialize(*dataEnd->Record.MutableWorker());
        dataEnd->Record.AddChildPartitionsIds(child.WorkerId());
        runtime.Send(new IEventHandle(s.Controller, s.Edges[0], dataEnd.Release()));
        s.Sync();
        s.ProcessQueues();

        const auto run = runtime.GrabEdgeEvent<TEvService::TEvRunWorker>(s.Edges[0]);
        UNIT_ASSERT_VALUES_EQUAL(TWorkerId::Parse(run->Get()->Record.GetWorker()), child);
        return child;
    }

    void SendHeartbeat(TSetup& s, const TWorkerId& worker, const TRowVersion& version) {
        auto heartbeat = MakeHolder<TEvService::TEvHeartbeat>();
        worker.Serialize(*heartbeat->Record.MutableWorker());
        version.ToProto(heartbeat->Record.MutableVersion());
        s.Env.GetRuntime().Send(new IEventHandle(s.Controller, s.Edges[0], heartbeat.Release()));
        s.Sync();
    }

    Y_UNIT_TEST(ShouldRemoveParentWhenChildReportsHeartbeat) {
        // given
        TSetup s(1, false, false, true);
        const auto child = EndWorkerWithChild(s);

        // when
        SendHeartbeat(s, child, TRowVersion(10, 1));

        // then
        s.ProcessQueues();
        s.ExpectStop(0);
        s.Env.GetRuntime().Send(new IEventHandle(s.Controller, s.Edges[0],
            new TEvService::TEvWorkerStatus(s.Worker, NKikimrReplication::TEvWorkerStatus::STATUS_STOPPED)));
        s.Sync();
        UNIT_ASSERT(!s.HasWorkerRow());
    }

    Y_UNIT_TEST(ShouldKeepParentWhenChildHasNoHeartbeat) {
        // given
        TSetup s(1, false, false, true);
        ui32 stops = 0;
        auto observer = s.Env.GetRuntime().AddObserver<TEvService::TEvStopWorker>([&](TEvService::TEvStopWorker::TPtr&) {
            ++stops;
        });

        // when
        EndWorkerWithChild(s);

        // then
        s.ProcessQueues(true);
        UNIT_ASSERT_VALUES_EQUAL(stops, 0);
        UNIT_ASSERT(s.HasWorkerRow());
    }

    bool HasCompletedSplitMergeWorkerRow(TSetup& s, const TWorkerId& worker) {
        NKikimrMiniKQL::TResult result;
        const auto query = Sprintf(R"((
            (let key '('('ReplicationId (Uint64 '%lu)) '('TargetId (Uint64 '%lu)) '('WorkerId (Uint64 '%lu))))
            (return (AsList (SetResult 'Worker (SelectRow 'CompletedSplitMergeWorkers key '('WorkerId)))))
        ))", worker.ReplicationId(), worker.TargetId(), worker.WorkerId());
        UNIT_ASSERT_VALUES_EQUAL(LocalQuery(s.Env.GetRuntime(), s.ControllerId, query, result), NKikimrProto::OK);
        return result.GetValue().GetStruct(0).GetOptional().HasOptional();
    }

    void StopWorker(TSetup& s, const TWorkerId& worker) {
        auto& runtime = s.Env.GetRuntime();
        const auto stop = runtime.GrabEdgeEvent<TEvService::TEvStopWorker>(s.Edges[0]);
        UNIT_ASSERT_VALUES_EQUAL(TWorkerId::Parse(stop->Get()->Record.GetWorker()), worker);
        runtime.Send(new IEventHandle(s.Controller, s.Edges[0],
            new TEvService::TEvWorkerStatus(worker, NKikimrReplication::TEvWorkerStatus::STATUS_STOPPED)));
        s.Sync();
    }

    Y_UNIT_TEST(ShouldDropLateHeartbeatWhenReplicationHasNoWorkers) {
        // given
        TSetup s(1, false, false, true);
        s.AlterState("Paused");
        s.ProcessQueues();
        StopWorker(s, s.Worker);
        UNIT_ASSERT(!s.HasWorkerRow());

        // when
        SendHeartbeat(s, s.Worker, TRowVersion(10, 1));

        // then
        const auto response = s.Env.Send<TEvTablet::TEvGetCountersResponse>(
            s.ControllerId, new TEvTablet::TEvGetCounters());
        std::optional<ui64> pending;
        for (const auto& counter : response->Get()->Record.GetTabletCounters().GetAppCounters().GetSimpleCounters()) {
            if (counter.GetName() == "ReplicationController/WorkersPendingHeartbeat") {
                pending = counter.GetValue();
            }
        }
        UNIT_ASSERT(pending);
        UNIT_ASSERT_VALUES_EQUAL_C(*pending, 0, "A heartbeat without workers keeps the heartbeat transaction looping");
    }

    TWorkerId RemoveParentAfterChildHeartbeat(TSetup& s) {
        const auto child = EndWorkerWithChild(s);
        SendHeartbeat(s, child, TRowVersion(10, 1));
        s.ProcessQueues();
        StopWorker(s, s.Worker);
        return child;
    }

    Y_UNIT_TEST(ShouldPersistCompletedTransitionWhenParentIsRemoved) {
        // given
        TSetup s(1, false, false, true);
        const auto child = EndWorkerWithChild(s);
        SendHeartbeat(s, child, TRowVersion(10, 1));
        s.ProcessQueues();

        // when
        StopWorker(s, s.Worker);

        // then
        UNIT_ASSERT(!s.HasWorkerRow());
        UNIT_ASSERT(HasCompletedSplitMergeWorkerRow(s, s.Worker));
    }

    Y_UNIT_TEST(ShouldNotRunRemovedParentWhenControllerRestarts) {
        // given
        TSetup s(1, false, false, true);
        RemoveParentAfterChildHeartbeat(s);
        auto& runtime = s.Env.GetRuntime();
        bool registered = false;
        ui32 removedParentRuns = 0;
        auto runs = runtime.AddObserver<TEvService::TEvRunWorker>([&](TEvService::TEvRunWorker::TPtr& ev) {
            if (TWorkerId::Parse(ev->Get()->Record.GetWorker()) != s.Worker) {
                return;
            }
            if (!ev->Get()->Record.HasController()) {
                registered = true;
            } else if (ev->GetRecipientRewrite() != s.Edges[0]) {
                ++removedParentRuns;
            }
        });

        // when
        s.Reboot();
        s.Status(0, false);

        // then
        runtime.WaitFor("worker registration", [&] { return registered; }, TDuration::Seconds(30));
        s.Sync();
        s.ProcessQueues(true);
        UNIT_ASSERT_VALUES_EQUAL(removedParentRuns, 0);
        UNIT_ASSERT(HasCompletedSplitMergeWorkerRow(s, s.Worker));
    }

    Y_UNIT_TEST(ShouldRunRemovedParentAgainWhenReplicationIsResumed) {
        // given
        TSetup s(1, false, false, true);
        auto& runtime = s.Env.GetRuntime();
        const auto child = RemoveParentAfterChildHeartbeat(s);
        UNIT_ASSERT(HasCompletedSplitMergeWorkerRow(s, s.Worker));

        // when
        s.AlterState("Paused");
        s.ProcessQueues();
        StopWorker(s, child);
        s.AlterState("StandBy");
        for (ui32 i = 0; i < 50; ++i) {
            s.ProcessQueues();
            runtime.SimulateSleep(TDuration::MilliSeconds(200));
        }

        // then
        const auto run = runtime.GrabEdgeEvent<TEvService::TEvRunWorker>(s.Edges[0], TDuration::Seconds(10));
        UNIT_ASSERT_C(run, "removed parent does not start after resume");
        UNIT_ASSERT_VALUES_EQUAL(TWorkerId::Parse(run->Get()->Record.GetWorker()), s.Worker);
        UNIT_ASSERT(!HasCompletedSplitMergeWorkerRow(s, s.Worker));
    }

    TWorkerId PartitionWorker(TSetup& s, ui64 offset) {
        return TWorkerId(s.Worker.ReplicationId(), s.Worker.TargetId(), s.Worker.WorkerId() + offset);
    }

    void SendDataEnd(TSetup& s, const TWorkerId& worker, const TVector<TWorkerId>& children,
            const TVector<TWorkerId>& adjacent = {}) {
        auto dataEnd = MakeHolder<TEvService::TEvWorkerDataEnd>();
        worker.Serialize(*dataEnd->Record.MutableWorker());
        for (const auto& child : children) {
            dataEnd->Record.AddChildPartitionsIds(child.WorkerId());
        }
        for (const auto& parent : adjacent) {
            dataEnd->Record.AddAdjacentPartitionsIds(parent.WorkerId());
        }
        s.Env.GetRuntime().Send(new IEventHandle(s.Controller, s.Edges[0], dataEnd.Release()));
        s.Sync();
        s.ProcessQueues();
    }

    THashSet<TWorkerId> GrabRuns(TSetup& s, ui32 count) {
        THashSet<TWorkerId> runs;
        for (ui32 i = 0; i < count; ++i) {
            const auto run = s.Env.GetRuntime().GrabEdgeEvent<TEvService::TEvRunWorker>(s.Edges[0]);
            runs.insert(TWorkerId::Parse(run->Get()->Record.GetWorker()));
        }
        return runs;
    }

    THashSet<TWorkerId> GrabStops(TSetup& s, ui32 count) {
        THashSet<TWorkerId> stops;
        for (ui32 i = 0; i < count; ++i) {
            const auto stop = s.Env.GetRuntime().GrabEdgeEvent<TEvService::TEvStopWorker>(s.Edges[0]);
            stops.insert(TWorkerId::Parse(stop->Get()->Record.GetWorker()));
        }
        return stops;
    }

    Y_UNIT_TEST(ShouldRemoveBothParentsWhenMergedChildReportsHeartbeat) {
        // given
        TSetup s(1, false, false, true);
        auto& runtime = s.Env.GetRuntime();
        const auto secondParent = PartitionWorker(s, 1);
        const auto child = PartitionWorker(s, 2);

        auto run = MakeHolder<TEvService::TEvRunWorker>();
        secondParent.Serialize(*run->Record.MutableWorker());
        runtime.Send(new IEventHandle(s.Controller, s.Edges[0], run.Release()));
        s.Sync();
        s.ProcessQueues();
        UNIT_ASSERT(GrabRuns(s, 1).contains(secondParent));

        SendDataEnd(s, s.Worker, {child}, {secondParent});
        SendDataEnd(s, secondParent, {child}, {s.Worker});
        UNIT_ASSERT(GrabRuns(s, 1).contains(child));

        // when
        SendHeartbeat(s, child, TRowVersion(10, 1));
        s.ProcessQueues();

        // then
        const auto stops = GrabStops(s, 2);
        UNIT_ASSERT(stops.contains(s.Worker));
        UNIT_ASSERT(stops.contains(secondParent));
    }

    Y_UNIT_TEST(ShouldRemoveParentWhenChildTransitionIsCompleted) {
        // given
        TSetup s(1, false, false, true);
        const auto firstChild = PartitionWorker(s, 1);
        const auto secondChild = PartitionWorker(s, 2);
        const auto firstGrandchild = PartitionWorker(s, 3);
        const auto secondGrandchild = PartitionWorker(s, 4);

        SendDataEnd(s, s.Worker, {firstChild, secondChild});
        UNIT_ASSERT_VALUES_EQUAL(GrabRuns(s, 2).size(), 2);
        SendHeartbeat(s, firstChild, TRowVersion(10, 1));

        SendDataEnd(s, firstChild, {firstGrandchild, secondGrandchild});
        UNIT_ASSERT_VALUES_EQUAL(GrabRuns(s, 2).size(), 2);
        SendHeartbeat(s, firstGrandchild, TRowVersion(11, 1));
        SendHeartbeat(s, secondGrandchild, TRowVersion(11, 1));
        s.ProcessQueues();
        StopWorker(s, firstChild);
        UNIT_ASSERT(HasCompletedSplitMergeWorkerRow(s, firstChild));

        // when
        SendHeartbeat(s, secondChild, TRowVersion(12, 1));
        s.ProcessQueues();

        // then
        StopWorker(s, s.Worker);
        UNIT_ASSERT(HasCompletedSplitMergeWorkerRow(s, s.Worker));
    }

    Y_UNIT_TEST(ShouldStopRemovedParentWhenNodeReconnects) {
        // given
        TSetup s(1, false, false, true);
        auto& runtime = s.Env.GetRuntime();
        const auto child = EndWorkerWithChild(s);
        SendHeartbeat(s, child, TRowVersion(10, 1));
        s.ProcessQueues();
        s.ExpectStop(0);
        s.Disconnect(0);
        runtime.SimulateSleep(TDuration::Seconds(1));
        UNIT_ASSERT(!s.HasWorkerRow());
        UNIT_ASSERT(HasCompletedSplitMergeWorkerRow(s, s.Worker));

        // when
        s.Env.SendAsync(s.Controller, new TEvPrivate::TEvRestoreSession(s.Edges[0].NodeId()));
        s.Sync();
        UNIT_ASSERT(runtime.GrabEdgeEvent<TEvService::TEvHandshake>(s.Edges[0]));
        s.Status(0);
        s.ProcessQueues();

        // then
        s.ExpectStop(0);
        UNIT_ASSERT(!s.HasWorkerRow());
    }

    Y_UNIT_TEST(ShouldKeepParentWhenReplicationIsNotGlobal) {
        // given
        TSetup s(1);
        ui32 stops = 0;
        auto observer = s.Env.GetRuntime().AddObserver<TEvService::TEvStopWorker>([&](TEvService::TEvStopWorker::TPtr&) {
            ++stops;
        });
        const auto child = EndWorkerWithChild(s);

        // when
        SendHeartbeat(s, child, TRowVersion(10, 1));

        // then
        s.ProcessQueues(true);
        UNIT_ASSERT_VALUES_EQUAL(stops, 0);
        UNIT_ASSERT(s.HasWorkerRow());
    }

    void AssignWriteTx(TSetup& s, const TRowVersion& version) {
        auto& runtime = s.Env.GetRuntime();
        runtime.Send(new IEventHandle(s.Controller, s.Edges[0], new TEvService::TEvGetTxId(TVector<TRowVersion>{version})));
        UNIT_ASSERT(runtime.GrabEdgeEvent<TEvService::TEvTxIdResult>(s.Edges[0]));
    }

    TTestActorRuntime::TEventObserverHolder DropCommits(TTestActorRuntime& runtime, ui32& commits) {
        return runtime.AddObserver<TEvTxUserProxy::TEvProposeTransaction>([&commits](TEvTxUserProxy::TEvProposeTransaction::TPtr& ev) {
            if (ev->Get()->Record.GetTransaction().HasCommitWrites()) {
                ++commits;
                ev.Reset();
            }
        });
    }

    TWorkerId RequestParentRemovalWithCoveredWrites(TSetup& s) {
        SendHeartbeat(s, s.Worker, TRowVersion(5000, 0));
        AssignWriteTx(s, TRowVersion(1, 0));
        const auto child = EndWorkerWithChild(s);
        SendHeartbeat(s, child, TRowVersion(10000, 0));
        s.ProcessQueues();
        return child;
    }

    Y_UNIT_TEST(ShouldCommitCoveredWritesWhenParentRemovalCompletesDuringHeartbeat) {
        // given
        TSetup s(1, false, false, true);
        auto& runtime = s.Env.GetRuntime();
        ui32 commits = 0;
        auto proposals = DropCommits(runtime, commits);
        const auto child = RequestParentRemovalWithCoveredWrites(s);
        s.ExpectStop(0);
        s.Sync();
        UNIT_ASSERT_VALUES_EQUAL(commits, 0);

        TVector<TEvBlobStorage::TEvPut::TPtr> puts;
        THashSet<ui32> heldCommitSteps;
        bool holdPuts = true;
        auto heldPuts = runtime.AddObserver<TEvBlobStorage::TEvPut>([&](TEvBlobStorage::TEvPut::TPtr& ev) {
            if (holdPuts && ev->Get()->Id.TabletID() == s.ControllerId) {
                heldCommitSteps.insert(ev->Get()->Id.Step());
                puts.push_back(std::move(ev));
            }
        });

        // when
        runtime.Send(new IEventHandle(s.Controller, s.Edges[0],
            new TEvService::TEvWorkerStatus(s.Worker, NKikimrReplication::TEvWorkerStatus::STATUS_STOPPED)));
        runtime.WaitFor("parent removal commit", [&] { return heldCommitSteps.size() >= 1; }, TDuration::Seconds(30));
        auto heartbeat = MakeHolder<TEvService::TEvHeartbeat>();
        child.Serialize(*heartbeat->Record.MutableWorker());
        TRowVersion(20000, 0).ToProto(heartbeat->Record.MutableVersion());
        runtime.Send(new IEventHandle(s.Controller, s.Edges[0], heartbeat.Release()));
        runtime.WaitFor("heartbeat commit", [&] { return heldCommitSteps.size() >= 2; }, TDuration::Seconds(30));
        holdPuts = false;
        for (auto& put : puts) {
            runtime.Send(put.Release());
        }

        // then
        runtime.WaitFor("covered writes commit", [&] { return commits == 1; }, TDuration::Seconds(30));
        UNIT_ASSERT(!s.HasWorkerRow());
    }

    Y_UNIT_TEST(ShouldCommitCoveredWritesWhenControllerRestartsAfterParentRemoval) {
        // given
        TSetup s(1, false, false, true);
        auto& runtime = s.Env.GetRuntime();
        ui32 commits = 0;
        auto proposals = DropCommits(runtime, commits);
        RequestParentRemovalWithCoveredWrites(s);
        StopWorker(s, s.Worker);
        runtime.WaitFor("commit before restart", [&] { return commits == 1; }, TDuration::Seconds(30));

        // when
        s.Reboot();

        // then
        runtime.WaitFor("covered writes commit", [&] { return commits == 2; }, TDuration::Seconds(30));
        UNIT_ASSERT(HasCompletedSplitMergeWorkerRow(s, s.Worker));
    }

    Y_UNIT_TEST(ShouldNotCommitWhenControllerRestartsAfterPauseRemovesLaggingWorker) {
        // given
        TSetup s(1, false, false, true);
        auto& runtime = s.Env.GetRuntime();
        ui32 commits = 0;
        auto proposals = DropCommits(runtime, commits);
        const auto lagging = PartitionWorker(s, 1);
        auto run = MakeHolder<TEvService::TEvRunWorker>();
        lagging.Serialize(*run->Record.MutableWorker());
        runtime.Send(new IEventHandle(s.Controller, s.Edges[0], run.Release()));
        s.Sync();
        s.ProcessQueues();
        UNIT_ASSERT(GrabRuns(s, 1).contains(lagging));
        SendHeartbeat(s, s.Worker, TRowVersion(20000, 0));
        SendHeartbeat(s, lagging, TRowVersion(5000, 0));
        AssignWriteTx(s, TRowVersion(1, 0));
        s.AlterState("Paused");
        s.ProcessQueues();
        UNIT_ASSERT(GrabStops(s, 2).contains(lagging));
        runtime.Send(new IEventHandle(s.Controller, s.Edges[0],
            new TEvService::TEvWorkerStatus(lagging, NKikimrReplication::TEvWorkerStatus::STATUS_STOPPED)));
        s.Sync();
        UNIT_ASSERT_VALUES_EQUAL(commits, 0);

        // when
        s.Reboot();

        // then
        s.ProcessQueues();
        UNIT_ASSERT_VALUES_EQUAL(commits, 0);
    }

    Y_UNIT_TEST(ShouldNotCommitWhenControllerRestartsAfterPauseRemovesLastWorkerOfLaggingTable) {
        // given
        TSetup s(1, false, false, true, true);
        auto& runtime = s.Env.GetRuntime();
        ui32 commits = 0;
        auto proposals = DropCommits(runtime, commits);
        const auto lagging = s.OtherTableWorker;
        SendHeartbeat(s, s.Worker, TRowVersion(20000, 0));
        SendHeartbeat(s, lagging, TRowVersion(5000, 0));
        AssignWriteTx(s, TRowVersion(1, 0));
        s.AlterState("Paused");
        s.ProcessQueues();
        UNIT_ASSERT(GrabStops(s, 2).contains(lagging));
        runtime.Send(new IEventHandle(s.Controller, s.Edges[0],
            new TEvService::TEvWorkerStatus(lagging, NKikimrReplication::TEvWorkerStatus::STATUS_STOPPED)));
        s.Sync();
        UNIT_ASSERT_VALUES_EQUAL(commits, 0);

        // when
        s.Reboot();

        // then
        s.ProcessQueues();
        UNIT_ASSERT_VALUES_EQUAL(commits, 0);
    }

    Y_UNIT_TEST(RecoveredWorkerAuthenticatesAndConsumesAfterDelayedSecret) {
        RecoverWithSecret(true, false, false, true);
    }

    Y_UNIT_TEST(DisconnectBeforeStopAcknowledgement) {
        TSetup s;

        // Both nodes report the same worker before the queued stops are sent.
        s.Status(1);
        s.Status(0);

        s.ProcessQueues();
        s.ExpectStop(0);
        s.ExpectStop(1);

        // The stop acknowledgement is lost with the session. The worker must
        // lose its owner so another node can adopt it, without a stale session ID.
        s.Disconnect(0);
        s.Status(1);

        s.Disconnect(1);

        s.Env.SendAsync(s.Controller, new TEvPrivate::TEvRestoreSession(s.Edges[0].NodeId()));
        s.Sync();
        UNIT_ASSERT(s.Env.GetRuntime().GrabEdgeEvent<TEvService::TEvHandshake>(s.Edges[0]));

        s.Status(0, false);
        s.ProcessQueues();
        s.ExpectRun(0);
    }

    Y_UNIT_TEST(OldNodeDisconnectKeepsNewOwner) {
        TSetup s;

        s.Status(1);
        s.ProcessQueues();
        s.ExpectStop(0);

        // An acknowledgement from the old node must not detach the new owner.
        ui32 duplicateRuns = 0;
        auto observer = s.Env.GetRuntime().AddObserver<TEvService::TEvRunWorker>(
            [&](TEvService::TEvRunWorker::TPtr&) { ++duplicateRuns; });

        s.Env.GetRuntime().Send(new IEventHandle(s.Controller, s.Edges[0],
            new TEvService::TEvWorkerStatus(s.Worker, NKikimrReplication::TEvWorkerStatus::STATUS_STOPPED)));
        s.Sync();
        s.ProcessQueues();
        UNIT_ASSERT_VALUES_EQUAL(duplicateRuns, 0);
        observer.Remove();

        s.Disconnect(0);
        s.Status(1);

        s.Disconnect(1);

        s.Env.SendAsync(s.Controller, new TEvPrivate::TEvRestoreSession(s.Edges[0].NodeId()));
        s.Sync();
        UNIT_ASSERT(s.Env.GetRuntime().GrabEdgeEvent<TEvService::TEvHandshake>(s.Edges[0]));

        s.Status(0, false);
        s.ProcessQueues();
        s.ExpectRun(0);
    }

    Y_UNIT_TEST(RemovalDetachesWorkerFromSession) {
        TSetup s;

        s.Env.SendAsync(s.Controller, new TEvPrivate::TEvRemoveWorker(
            s.Worker.ReplicationId(), s.Worker.TargetId(), s.Worker.WorkerId()));
        s.Sync();
        s.ProcessQueues();
        s.ExpectStop(0);

        s.Env.GetRuntime().Send(new IEventHandle(s.Controller, s.Edges[0],
            new TEvService::TEvWorkerStatus(s.Worker, NKikimrReplication::TEvWorkerStatus::STATUS_STOPPED)));
        s.Sync();

        // Wait for the removal transaction before reusing the same worker ID.
        NKikimrMiniKQL::TResult result;
        const auto query = Sprintf(R"((
            (let key '('('ReplicationId (Uint64 '%lu)) '('TargetId (Uint64 '%lu)) '('WorkerId (Uint64 '%lu))))
            (return (AsList (SetResult 'Worker (SelectRow 'Workers key '('WorkerId)))))
        ))", s.Worker.ReplicationId(), s.Worker.TargetId(), s.Worker.WorkerId());
        UNIT_ASSERT_VALUES_EQUAL(LocalQuery(s.Env.GetRuntime(), s.ControllerId, query, result), NKikimrProto::OK);
        UNIT_ASSERT_C(!result.GetValue().GetStruct(0).GetOptional().HasOptional(), result.ShortDebugString());

        s.Sync();
        s.Status(1);

        // A stale entry in node 0's session would clear node 1's new owner
        // and incorrectly boot a second copy when node 0 disconnects.
        ui32 duplicateRuns = 0;
        auto observer = s.Env.GetRuntime().AddObserver<TEvService::TEvRunWorker>(
            [&](TEvService::TEvRunWorker::TPtr&) { ++duplicateRuns; });

        s.Disconnect(0);
        s.ProcessQueues();
        UNIT_ASSERT_VALUES_EQUAL(duplicateRuns, 0);
    }

    // The node is still in discovery, so the session is restored after a disconnect.
    // A failed restore handshake is reported the way interconnect does for an event
    // with FlagSubscribeOnSession: TEvNodeDisconnected to the sender.
    Y_UNIT_TEST(WorkerBootsAfterFailedRestoreHandshake) {
        TSetup s(1);
        auto& runtime = s.Env.GetRuntime();
        const auto nodeId = s.Edges[0].NodeId();

        ui32 dropped = 0;
        bool dropHandshake = true;
        auto observer = runtime.AddObserver<TEvService::TEvHandshake>([&](TEvService::TEvHandshake::TPtr& ev) {
            if (!dropHandshake || ev->GetRecipientRewrite().NodeId() != nodeId) {
                return;
            }
            ++dropped;
            runtime.Send(new IEventHandle(ev->Sender, ev->Sender, new TEvInterconnect::TEvNodeDisconnected(nodeId)));
            ev.Reset();
        });

        s.Disconnect(0);
        runtime.DispatchEvents({}, TDuration::Seconds(5));
        UNIT_ASSERT_C(dropped > 1, "restore is not retried after a failed handshake, dropped: " << dropped);
        dropHandshake = false;
        observer.Remove();

        const auto handshake = runtime.GrabEdgeEvent<TEvService::TEvHandshake>(s.Edges[0], TDuration::Seconds(15));
        UNIT_ASSERT_C(handshake, "no handshake after the node returns");

        s.Status(0, false);
        s.ProcessQueues();
        s.ExpectRun(0);
    }

    // The stop is sent, then the node disconnects before STATUS_STOPPED arrives.
    // DeleteSession moves the worker back to BootQueue regardless of RemoveQueue,
    // so the removal never completes.
    Y_UNIT_TEST(TransferRemovalCompletesWhenStopAcknowledgementIsLost) {
        TSetup s(2, false, true);
        auto& runtime = s.Env.GetRuntime();

        s.Env.SendAsync(s.Controller, new TEvPrivate::TEvRemoveWorker(
            s.Worker.ReplicationId(), s.Worker.TargetId(), s.Worker.WorkerId()));
        s.Sync();
        s.ProcessQueues();
        s.ExpectStop(0);

        ui32 runs = 0;
        auto observer = runtime.AddObserver<TEvService::TEvRunWorker>(
            [&](TEvService::TEvRunWorker::TPtr&) { ++runs; });

        s.Disconnect(0);
        for (ui32 i = 0; i < 10; ++i) {
            s.ProcessQueues();
        }
        UNIT_ASSERT_VALUES_EQUAL_C(runs, 0, "worker pending removal was booted again");

        runtime.SimulateSleep(TDuration::Seconds(1));
        UNIT_ASSERT_C(!s.HasWorkerRow(), "worker pending removal is never removed");
    }

    // Incident scenario: a transfer is paused while nodes restart. The node with
    // the worker restarts after the stop is sent, the acknowledgement is lost.
    // The worker stays in RemoveQueue forever, the target never leaves Alter,
    // and neither pause nor resume can recover it; only a controller restart can.
    void ResumeAfterPauseWithLostStopAcknowledgement(bool transfer) {
        TSetup s(1, false, transfer);
        auto& runtime = s.Env.GetRuntime();
        const auto nodeId = s.Edges[0].NodeId();

        s.ReportLag(0, TDuration::Seconds(5));
        s.ExpectLagCounters(TDuration::Seconds(5), 0);
        s.AlterState("Paused");
        s.ProcessQueues();
        s.ExpectStop(0);
        s.ExpectLagCounters(TDuration::Zero(), 1);

        // The node restarts: the acknowledgement is lost, the new process has no workers.
        s.Disconnect(0);
        s.Env.SendAsync(s.Controller, new TEvPrivate::TEvRestoreSession(nodeId));
        s.Sync();
        UNIT_ASSERT(runtime.GrabEdgeEvent<TEvService::TEvHandshake>(s.Edges[0]));
        s.Status(0, false);
        s.ProcessQueues();
        s.ExpectLagCounters(TDuration::Zero(), 1);

        s.AlterState("StandBy");
        for (ui32 i = 0; i < 50; ++i) {
            s.ProcessQueues();
            runtime.SimulateSleep(TDuration::MilliSeconds(200));
        }

        const auto run = runtime.GrabEdgeEvent<TEvService::TEvRunWorker>(s.Edges[0], TDuration::Seconds(10));
        UNIT_ASSERT_C(run, "worker does not start after resume");
        s.ExpectLagCounters(TDuration::Zero(), 1);
        s.ReportLag(0, TDuration::Seconds(1));
        s.ExpectLagCounters(TDuration::Seconds(1), 0);
    }

    Y_UNIT_TEST(TransferResumeAfterPauseWithLostStopAcknowledgement) {
        ResumeAfterPauseWithLostStopAcknowledgement(true);
    }

    Y_UNIT_TEST(ReplicationResumeAfterPauseWithLostStopAcknowledgement) {
        ResumeAfterPauseWithLostStopAcknowledgement(false);
    }

    // The same pause and resume with a delivered acknowledgement.
    Y_UNIT_TEST(TransferResumeAfterPause) {
        TSetup s(1, false, true);
        auto& runtime = s.Env.GetRuntime();

        s.AlterState("Paused");
        s.ProcessQueues();
        s.ExpectStop(0);
        runtime.Send(new IEventHandle(s.Controller, s.Edges[0],
            new TEvService::TEvWorkerStatus(s.Worker, NKikimrReplication::TEvWorkerStatus::STATUS_STOPPED)));
        s.Sync();

        s.AlterState("StandBy");
        for (ui32 i = 0; i < 50; ++i) {
            s.ProcessQueues();
            runtime.SimulateSleep(TDuration::MilliSeconds(200));
        }

        const auto run = runtime.GrabEdgeEvent<TEvService::TEvRunWorker>(s.Edges[0], TDuration::Seconds(10));
        UNIT_ASSERT_C(run, "transfer worker does not start after resume");
    }

    Y_UNIT_TEST(MonitoringMemoryAndPersistedTables) {
        TSetup s;
        const auto memory = s.Monitoring();
        for (TStringBuf expected : {"Replication controller", "In memory", "Persisted tables",
                "/Root/replica", "Workers", "Sessions", "Pipeline", "Schema barriers", "Index builds"}) {
            UNIT_ASSERT_C(memory.Contains(expected), expected);
        }
        for (const TString table : {"Replications", "Targets", "SrcStreams", "Workers", "TxIds",
                "SysParams", "SchemaBarrierWorkers", "IndexBuildWorkers"}) {
            const auto storage = s.Monitoring({{"view", "storage"}, {"table", table}});
            UNIT_ASSERT_C(storage.Contains("<h3>" + table + "</h3>"), storage);
            UNIT_ASSERT_C(storage.Contains("Read-only snapshot"), storage);
            UNIT_ASSERT_C(!storage.Contains("Cannot decode"), storage);
        }
        const auto storedTargets = s.Monitoring({{"view", "storage"}, {"table", "Targets"}});
        UNIT_ASSERT_C(storedTargets.Contains("/Root/replica"), storedTargets);

        const auto filtered = s.Monitoring({{"rid", ToString(Max<ui64>())}});
        UNIT_ASSERT_C(filtered.Contains("is not present in memory"), filtered);
        UNIT_ASSERT_C(!filtered.Contains("/Root/replica"), filtered);
        const auto secondPage = s.Monitoring({{"page", "1"}});
        UNIT_ASSERT_C(secondPage.Contains("Previous page"), secondPage);
        UNIT_ASSERT_C(secondPage.Contains("No entries on this page"), secondPage);
        UNIT_ASSERT_C(!secondPage.Contains("/Root/replica"), secondPage);
    }

    Y_UNIT_TEST(MonitoringEscapesErrorsAndRejectsInvalidParameters) {
        TSetup s;
        const TString error = "source <script>alert('error')</script> & destination";
        s.Env.GetRuntime().Send(new IEventHandle(s.Controller, s.Edges[0], new TEvService::TEvWorkerStatus(
            s.Worker, NKikimrReplication::TEvWorkerStatus::STATUS_STOPPED,
            NKikimrReplication::TEvWorkerStatus::REASON_ERROR, error)));
        s.Sync();

        for (const auto& parameters : TVector<TVector<std::pair<TString, TString>>>{
                {}, {{"view", "storage"}, {"table", "Replications"}}, {{"view", "storage"}, {"table", "Targets"}}}) {
            const auto page = s.Monitoring(parameters);
            UNIT_ASSERT_C(!page.Contains(error), page);
            UNIT_ASSERT_C(page.Contains("&lt;script&gt;alert(&#39;error&#39;)&lt;/script&gt; &amp; destination"), page);
        }
        const auto invalidId = s.Monitoring({{"rid", "<script>"}});
        UNIT_ASSERT_C(invalidId.Contains("Invalid replication ID"), invalidId);
        const auto invalidPage = s.Monitoring({{"page", "-1"}});
        UNIT_ASSERT_C(invalidPage.Contains("Invalid page number"), invalidPage);
        const auto invalidTable = s.Monitoring({{"view", "storage"}, {"table", "<script>untrusted-table</script>"}});
        UNIT_ASSERT_C(invalidTable.Contains("Unknown persisted table"), invalidTable);
        UNIT_ASSERT_C(!invalidTable.Contains("untrusted-table"), invalidTable);
        for (const TString cursor : {"1", "1,2,3,4", "-1,2,3", "1,2,<script>"}) {
            const auto invalidCursor = s.Monitoring({{"view", "storage"}, {"table", "Workers"}, {"from", cursor}});
            UNIT_ASSERT_C(invalidCursor.Contains("Invalid table cursor"), invalidCursor);
        }
    }

    Y_UNIT_TEST(MonitoringReadsStorageIndependentlyAndPaginates) {
        TSetup s;
        NKikimrMiniKQL::TResult result;
        const auto query = Sprintf(R"((
            (let key '('('ReplicationId (Uint64 '%lu)) '('Id (Uint64 '%lu))))
            (return (AsList (UpdateRow 'Targets key '('('DstPath (Utf8 '/Root/persisted-only))))))
        ))", s.Worker.ReplicationId(), s.Worker.TargetId());
        UNIT_ASSERT_VALUES_EQUAL(LocalQuery(s.Env.GetRuntime(), s.ControllerId, query, result), NKikimrProto::OK);
        UNIT_ASSERT(s.Monitoring().Contains("/Root/replica"));
        UNIT_ASSERT(!s.Monitoring().Contains("/Root/persisted-only"));
        const auto targets = s.Monitoring({{"view", "storage"}, {"table", "Targets"}});
        UNIT_ASSERT_C(targets.Contains("/Root/persisted-only"), targets);

        TStringBuilder updates;
        updates << "((return (AsList ";
        for (ui32 id = 100; id <= 200; ++id) {
            updates << "(UpdateRow 'SysParams '('('Id (Uint32 '" << id << "))) "
                << "'('('IntValue (Uint64 '" << id << ")) "
                << "'('TextValue (Utf8 'monitoring-secret)) '('BinaryValue (String 'monitoring-secret)))) ";
        }
        updates << ")))";
        UNIT_ASSERT_VALUES_EQUAL(LocalQuery(s.Env.GetRuntime(), s.ControllerId, updates, result), NKikimrProto::OK);
        const auto first = s.Monitoring({{"view", "storage"}, {"table", "SysParams"}});
        UNIT_ASSERT_C(first.Contains("Next page"), first);
        UNIT_ASSERT_C(first.Contains("from=199"), first);
        UNIT_ASSERT_C(!first.Contains("<td>200</td>"), first);
        UNIT_ASSERT_C(!first.Contains("monitoring-secret"), first);
        const auto next = s.Monitoring({{"view", "storage"}, {"table", "SysParams"}, {"from", "199"}});
        UNIT_ASSERT_C(next.Contains("<td>199</td>"), next);
        UNIT_ASSERT_C(next.Contains("<td>200</td>"), next);
        UNIT_ASSERT_C(!next.Contains("Next page"), next);
        UNIT_ASSERT_C(!next.Contains("monitoring-secret"), next);
    }
}

}
