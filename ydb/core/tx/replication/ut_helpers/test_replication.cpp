#include "mock_service.h"
#include "test_replication.h"
#include "test_table.h"

#include <ydb/core/testlib/tx_helpers.h>
#include <ydb/core/tx/replication/controller/private_events.h>

#include <util/string/builder.h>
#include <util/string/join.h>
#include <util/string/printf.h>

#include <optional>

namespace NKikimr::NReplication::NTestHelpers {

namespace {

class TWorkerStartCounter: public TDecorator {
public:
    TWorkerStartCounter(THolder<IActor> actor, TActorId notify, std::shared_ptr<std::atomic<ui32>> starts)
        : TDecorator(std::move(actor))
        , Notify(notify)
        , Starts(std::move(starts))
    {}

    bool DoBeforeReceiving(TAutoPtr<IEventHandle>& ev, const TActorContext& ctx) override {
        if (ev->GetTypeRewrite() == TEvService::TEvRunWorker::EventType) {
            ++*Starts;
        } else if (ev->GetTypeRewrite() == TEvService::TEvHandshake::EventType) {
            auto copy = MakeHolder<TEvService::TEvHandshake>();
            copy->Record.CopyFrom(ev->Get<TEvService::TEvHandshake>()->Record);
            ctx.Send(Notify, copy.Release());
        }
        return true;
    }

private:
    const TActorId Notify;
    const std::shared_ptr<std::atomic<ui32>> Starts;
};

}   // anonymous namespace

TEvService::TEvSchemaChangeReport* MakeSchemaChangeReport(
        const TWorkerId& id, const NKikimrReplication::TSchemaChange& schema,
        bool applied, bool completed)
{
    auto* event = new TEvService::TEvSchemaChangeReport();
    id.Serialize(*event->Record.MutableWorker());
    event->Record.MutableSchema()->CopyFrom(schema);
    event->Record.SetApplied(applied);
    event->Record.SetCompleted(completed);
    return event;
}

bool WaitFor(const std::function<bool()>& predicate, ui32 attempts,
    TDuration delay)
{
    for (ui32 attempt = 0; attempt < attempts; ++attempt) {
        if (predicate()) {
            return true;
        }

        Sleep(delay);
    }

    return false;
}

void CompleteSchemaChange(TTestEnv& env, ui64 controllerId, const TWorkerId& worker,
        const NKikimrReplication::TSchemaChange& schema)
{
    env.Send<TEvService::TEvSchemaChangeResult>(controllerId, MakeSchemaChangeReport(worker, schema, true));
    env.Send<TEvService::TEvSchemaChangeResult>(controllerId, MakeSchemaChangeReport(worker, schema, false, true));
}

void CreateSourceTable(TTestEnv& env, const TString& name, TMaybe<ui32> partitions) {
    env.CreateTable("/Root", *MakeTableDescription(TTestTableDescription{
        .Name = name,
        .KeyColumns = {"key"},
        .Columns = {
            {.Name = "key", .Type = "Uint32"},
            {.Name = "value", .Type = "Utf8"},
        },
        .ReplicationConfig = Nothing(),
        .UniformPartitions = partitions,
    }));
}

NYdb::NTable::TTableClient CreateTableClient(TTestEnv& env) {
    auto settings = NYdb::NTable::TClientSettings()
        .DiscoveryEndpoint(env.GetEndpoint())
        .Database(env.GetDatabase());
    return NYdb::NTable::TTableClient(env.GetDriver(), settings);
}

NKikimrMiniKQL::TResult ReadControllerQuery(
        TTestActorRuntime& runtime,
        ui64 controllerId,
        const TString& query)
{
    NKikimrMiniKQL::TResult result;
    UNIT_ASSERT_VALUES_EQUAL(LocalQuery(runtime, controllerId, query, result), NKikimrProto::OK);
    return result;
}

NYdb::NTable::TSession CreateTableSession(TTestEnv& env, NYdb::NTable::TTableClient& client) {
    std::optional<NYdb::NTable::TSession> session;
    const auto status = env.RunCall([&] {
        return client.RetryOperationSync([&](NYdb::NTable::TTableClient& tableClient) {
            auto result = tableClient.CreateSession().GetValueSync();
            if (!result.IsSuccess()) {
                return result;
            }

            session = result.GetSession();
            return result;
        });
    });
    UNIT_ASSERT_C(status.IsSuccess(), status.GetIssues().ToString());
    return *session;
}

TReplicationTestInfo StartReplication(
        TTestEnv& env,
        int targetCount,
        const TString& token,
        bool globalConsistency, bool withIndex,
        NKikimrSchemeOp::EIndexType indexType, bool mockService,
        TMaybe<bool> initialScan,
        std::shared_ptr<std::atomic<ui32>> workerStarts,
        TMaybe<ui32> sourcePartitions,
        TDuration commitInterval,
        bool twinDestinations)
{
    auto client = CreateTableClient(env);
    auto session = env.RunCall([&] {
        auto result = client.CreateSession().GetValueSync();
        UNIT_ASSERT_VALUES_EQUAL_C(result.GetStatus(), NYdb::EStatus::SUCCESS, result.GetIssues().ToString());
        return result.GetSession();
    });
    for (int i = 1; i <= targetCount; ++i) {
        if (withIndex) {
            const auto status = env.RunCall([&] {
                return session.ExecuteSchemeQuery(Sprintf(R"(
                    CREATE TABLE `/Root/table%i` (
                        key Uint32, value Utf8, PRIMARY KEY (key),
                        INDEX by_value GLOBAL %s ON (value)
                    );
                )", i, indexType == NKikimrSchemeOp::EIndexTypeGlobalAsync ? "ASYNC" : "SYNC")).GetValueSync();
            });
            UNIT_ASSERT_C(status.IsSuccess(), status.GetIssues().ToString());
        } else {
            CreateSourceTable(env, Sprintf("table%i", i), sourcePartitions);
        }
    }

    THolder<IActor> serviceActor(mockService
        ? CreateReplicationMockService(env.GetSender())
        : CreateReplicationService());
    if (workerStarts) {
        serviceActor.Reset(new TWorkerStartCounter(std::move(serviceActor), env.GetSender(), workerStarts));
    }
    const auto service = env.GetRuntime().Register(serviceActor.Release());
    env.GetRuntime().RegisterService(MakeReplicationServiceId(env.GetRuntime().GetNodeId(0)), service);

    TVector<TString> targets(::Reserve(targetCount));
    for (int i = 1; i <= targetCount; ++i) {
        targets.push_back(Sprintf("`/Root/table%i` AS `/Root/replica%i`", i, i));
        if (twinDestinations) {
            targets.push_back(Sprintf("`/Root/table%i` AS `/Root/twin%i`", i, i));
        }
    }

    TVector<TString> params = {Sprintf(R"(CONNECTION_STRING = "grpc://%s/?database=/Root")", env.GetEndpoint().c_str())};
    if (token) {
        params.push_back(Sprintf(R"(TOKEN = "%s")", token.c_str()));
    }
    if (globalConsistency) {
        params.push_back(R"(CONSISTENCY_LEVEL = "GLOBAL")");
        params.push_back(Sprintf(R"(COMMIT_INTERVAL = Interval("PT%luS"))", commitInterval.Seconds()));
    }
    if (initialScan) {
        params.push_back(TStringBuilder() << "INITIAL_SCAN = " << (*initialScan ? "TRUE" : "FALSE"));
    }

    const auto status = env.RunCall([&] {
        return session.ExecuteSchemeQuery(Sprintf(R"(
            CREATE ASYNC REPLICATION `replication` FOR %s WITH (%s);
        )", JoinSeq(", ", targets).c_str(), JoinSeq(", ", params).c_str())).GetValueSync();
    });
    UNIT_ASSERT_VALUES_EQUAL_C(status.GetStatus(), NYdb::EStatus::SUCCESS, status.GetIssues().ToString());

    const auto desc = env.GetDescription("/Root/replication").GetPathDescription().GetReplicationDescription();
    TReplicationTestInfo info;
    info.ControllerId = desc.GetControllerId();
    info.PathId = env.GetPathId("/Root/replication");
    info.Config.CopyFrom(desc.GetConfig());

    if (mockService || workerStarts) {
        const auto handshake = env.GetRuntime().GrabEdgeEvent<TEvService::TEvHandshake>(env.GetSender());
        info.Generation = handshake->Get()->Record.GetController().GetGeneration();
        if (mockService) {
            env.SendAsync(info.ControllerId, new TEvService::TEvStatus());
        }
    }

    return info;
}

void AttachWorkers(TTestEnv& env, ui64 controllerId, std::initializer_list<TWorkerId> workers, bool rowIndexHeartbeats) {
    auto status = MakeHolder<TEvService::TEvStatus>();
    status->Record.SetSupportsRowIndexHeartbeats(rowIndexHeartbeats);
    for (const auto& id : workers) {
        id.Serialize(*status->Record.AddWorkers());
    }

    env.SendAsync(controllerId, status.Release());
}

ui32 ReadSchemaBarrierPhase(TTestEnv& env, ui64 controllerId, const TWorkerId& worker) {
    const auto result = ReadControllerQuery(env.GetRuntime(), controllerId, Sprintf(R"((
        (let key '('('ReplicationId (Uint64 '%lu)) '('Id (Uint64 '%lu))))
        (return (AsList (SetResult 'Barrier (SelectRow 'Targets key '('SchemaBarrierPhase)))))
    ))", worker.ReplicationId(), worker.TargetId()));
    return result.GetValue().GetStruct(0).GetOptional().GetOptional().GetStruct(0).GetOptional().GetUint32();
}

void WaitForAppliedSchemaBarrier(TTestEnv& env, ui64 controllerId, const TWorkerId& worker) {
    constexpr ui32 AppliedPhase = 3;
    const bool applied = WaitFor([&] {
        return ReadSchemaBarrierPhase(env, controllerId, worker) == AppliedPhase;
    }, 100, TDuration::MilliSeconds(20));
    UNIT_ASSERT_C(applied, "Schema barrier did not reach Applied");
}

TWorkerId RegisterSecondWorkerAndCompleteSet(TTestEnv& env, ui64 controllerId, const TWorkerId& first) {
    const TWorkerId second(first.ReplicationId(), first.TargetId(), first.WorkerId() + 1);
    auto run = MakeHolder<TEvService::TEvRunWorker>();
    second.Serialize(*run->Record.MutableWorker());
    env.SendAsync(controllerId, run.Release());
    env.SendAsync(controllerId, new NController::TEvPrivate::TEvCompleteWorkerSet(first.ReplicationId(), first.TargetId()));
    AttachWorkers(env, controllerId, {first, second});
    return second;
}

TEvController::TEvDescribeReplicationResult::TPtr DescribeReplication(TTestEnv& env, const TReplicationTestInfo& info) {
    auto request = MakeHolder<TEvController::TEvDescribeReplication>();
    info.PathId.ToProto(request->Record.MutablePathId());
    return env.Send<TEvController::TEvDescribeReplicationResult>(info.ControllerId, std::move(request));
}

ui32 RestartController(TTestEnv& env, ui64 controllerId) {
    env.SendAsync(controllerId, new TEvents::TEvPoisonPill());
    const auto handshake = env.GetRuntime().GrabEdgeEvent<TEvService::TEvHandshake>(env.GetSender());
    return handshake->Get()->Record.GetController().GetGeneration();
}

}   // namespace NKikimr::NReplication::NTestHelpers
