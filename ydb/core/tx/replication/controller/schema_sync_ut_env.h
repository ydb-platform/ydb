#pragma once

#include "private_events.h"
#include "public_events.h"

#include <ydb/core/tx/replication/service/service.h>
#include <ydb/public/lib/yson_value/ydb_yson_value.h>

#include <ydb/core/base/statestorage.h>
#include <ydb/core/base/tablet.h>
#include <ydb/core/protos/replication.pb.h>
#include <ydb/core/protos/schemeshard/operations.pb.h>
#include <ydb/core/testlib/tablet_helpers.h>
#include <ydb/core/testlib/tx_helpers.h>
#include <ydb/core/tx/replication/ut_helpers/test_env.h>
#include <ydb/core/tx/schemeshard/schemeshard.h>
#include <ydb/library/mkql_proto/protos/minikql.pb.h>
#include <ydb/public/sdk/cpp/include/ydb-cpp-sdk/client/table/table.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/hash_set.h>
#include <util/system/mutex.h>

#include <atomic>
#include <memory>
#include <optional>

namespace NKikimr::NReplication::NController {

struct TStopWorkerLog {
    TMutex Lock;
    THashSet<TWorkerId> Workers;
};

// Forwards everything to the replication service; holds TEvStopWorker and TEvSchemaChangeResult while closed.
class TServiceGate: public TActor<TServiceGate> {
public:
    static constexpr ui64 ReleaseTag = 0x6a7e;
    static constexpr ui64 ReleaseSchemaResultsTag = 0x6a7f;

    TServiceGate(const TActorId& service, std::shared_ptr<std::atomic<bool>> closed,
            std::shared_ptr<std::atomic<bool>> schemaResultsClosed, std::shared_ptr<TStopWorkerLog> stops)
        : TActor(&TThis::StateWork)
        , Service(service)
        , Closed(std::move(closed))
        , SchemaResultsClosed(std::move(schemaResultsClosed))
        , Stops(std::move(stops))
    {
    }

    STATEFN(StateWork) {
        if (ev->GetTypeRewrite() == TEvents::TSystem::Wakeup) {
            const auto tag = ev->Get<TEvents::TEvWakeup>()->Tag;
            if (tag == ReleaseTag || tag == ReleaseSchemaResultsTag) {
                auto& held = tag == ReleaseTag ? Held : HeldSchemaResults;
                for (auto& event : held) {
                    TActivationContext::Forward(event, Service);
                }
                held.clear();
                return;
            }
        }
        if (ev->GetTypeRewrite() == TEvService::EvStopWorker) {
            TGuard<TMutex> guard(Stops->Lock);
            Stops->Workers.insert(TWorkerId::Parse(ev->Get<TEvService::TEvStopWorker>()->Record.GetWorker()));
        }
        if (ev->GetTypeRewrite() == TEvService::EvStopWorker && Closed->load()) {
            Held.push_back(ev);
            return;
        }
        if (ev->GetTypeRewrite() == TEvService::EvSchemaChangeResult && SchemaResultsClosed->load()) {
            HeldSchemaResults.push_back(ev);
            return;
        }
        TActivationContext::Forward(ev, Service);
    }

private:
    const TActorId Service;
    std::shared_ptr<std::atomic<bool>> Closed;
    std::shared_ptr<std::atomic<bool>> SchemaResultsClosed;
    std::shared_ptr<TStopWorkerLog> Stops;
    TVector<TAutoPtr<IEventHandle>> Held;
    TVector<TAutoPtr<IEventHandle>> HeldSchemaResults;
};

// Two clusters; replication /Root/src -> /Root/dst created by ModifyScheme with SchemaSync in the config.
class TSchemaSyncEnv {
public:
    using TEnv = NReplication::NTestHelpers::TEnv<>;
    using TFeatureFlags = NReplication::NTestHelpers::TFeatureFlags;

    static constexpr const char* ReplicationPath = "/Root/replication";
    // Rounds against it fail only after the request timeout and change nothing but the round issue.
    static constexpr const char* UnreachableEndpoint = "localhost:1";

    static TFeatureFlags DefaultFlags() {
        TFeatureFlags flags;
        flags.FeatureFlags.SetEnableAsyncReplicationSchemaChanges(true);
        flags.FeatureFlags.SetEnableAsyncReplicationSchemaSync(true);
        return flags;
    }

    explicit TSchemaSyncEnv(bool schemaSync = true, const TFeatureFlags& flags = DefaultFlags(),
            const TVector<TString>& sourceSetup = {}, const TString& srcRoot = "/Root/src",
            const TString& endpointOverride = {})
        : Source(flags)
        , Destination(flags)
    {
        Source.RunCall([&] {
            UNIT_ASSERT_VALUES_EQUAL(Source.MkDir("/Root", "src"), NMsgBusProxy::MSTATUS_OK);
        });
        for (const auto& query : sourceSetup) {
            Exec(Source, query);
        }
        auto& runtime = Destination.GetRuntime();
        runtime.GetAppData().ReplicationConfig.SetSchemaSyncPollIntervalSeconds(1);
        const auto service = runtime.Register(CreateReplicationService());
        ServiceGate = runtime.Register(new TServiceGate(service, StopWorkerHeld, SchemaChangeResultHeld, StoppedWorkers));
        runtime.RegisterService(MakeReplicationServiceId(runtime.GetNodeId(0)), ServiceGate);
        CreateReplication(schemaSync, srcRoot, endpointOverride ? endpointOverride : Source.GetEndpoint());
        ControllerId = Destination.GetDescription(ReplicationPath)
            .GetPathDescription().GetReplicationDescription().GetControllerId();
        UNIT_ASSERT(ControllerId);
        ReplicationPathId = Destination.GetPathId(ReplicationPath);
        if (schemaSync && srcRoot == "/Root/src") {
            UNIT_ASSERT(Describe().GetSchemaSync().GetEnabled());
        }
    }

    template <typename TPredicate>
    void WaitFor(TPredicate&& predicate, TStringBuf description, TDuration timeout = TDuration::Seconds(60)) {
        const auto deadline = TInstant::Now() + timeout;
        while (!predicate()) {
            UNIT_ASSERT_C(TInstant::Now() < deadline, "Timed out waiting for " << description);
            Sleep(TDuration::MilliSeconds(100));
        }
    }

    TString Read(TEnv& env, const TString& table) {
        NYdb::NTable::TTableClient client(env.GetDriver());
        auto session = env.RunCall([&] { return client.CreateSession().GetValueSync().GetSession(); });
        const auto result = env.RunCall([&] {
            return session.ExecuteDataQuery(TStringBuilder() << "SELECT * FROM `" << table << "` ORDER BY key;",
                NYdb::NTable::TTxControl::BeginTx().CommitTx()).GetValueSync();
        });
        if (!result.IsSuccess()) {
            return TStringBuilder() << "error: " << result.GetIssues().ToOneLineString();
        }
        return NYdb::FormatResultSetYson(result.GetResultSet(0));
    }

    void ExecData(TEnv& env, const TString& query) {
        NYdb::NTable::TTableClient client(env.GetDriver());
        // a write can race with the controller altering the source table (cdc stream)
        const auto result = env.RunCall([&] {
            return client.RetryOperationSync([&](NYdb::NTable::TSession session) -> NYdb::TStatus {
                return session.ExecuteDataQuery(query, NYdb::NTable::TTxControl::BeginTx().CommitTx()).GetValueSync();
            });
        });
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
    }

    // Waits for a round that started after now to complete.
    NKikimrReplication::TEvDescribeReplicationResult WaitRound() {
        const auto since = TInstant::Now();
        NKikimrReplication::TEvDescribeReplicationResult result;
        WaitFor([&] {
            result = Describe();
            const auto& state = result.GetSchemaSync();
            return state.HasLastRoundTime()
                && TInstant::Seconds(state.GetLastRoundTime().seconds()) + TDuration::MicroSeconds(state.GetLastRoundTime().nanos() / 1000) > since;
        }, "schema sync round");
        return result;
    }

    static NKikimrReplication::TReplicationConfig MakeConfig(const TString& endpoint, bool schemaSync,
            const TString& srcRoot = "/Root/src") {
        NKikimrReplication::TReplicationConfig config;
        auto& params = *config.MutableSrcConnectionParams();
        params.SetEndpoint(endpoint);
        params.SetDatabase("/Root");
        params.MutableOAuthToken()->SetToken("root@builtin");
        config.MutableConsistencySettings()->MutableRow();
        auto& target = *config.MutableSpecific()->AddTargets();
        target.SetSrcPath(srcRoot);
        target.SetDstPath("/Root/dst");
        if (schemaSync) {
            config.MutableSchemaSync()->SetEnabled(true);
        }
        return config;
    }

    void Exec(TEnv& env, const TString& query) {
        NYdb::NTable::TTableClient client(env.GetDriver());
        // a scheme op can race with the controller altering the source table (cdc stream)
        const auto result = env.RunCall([&] {
            return client.RetryOperationSync([&](NYdb::NTable::TSession session) -> NYdb::TStatus {
                return session.ExecuteSchemeQuery(query).GetValueSync();
            });
        });
        UNIT_ASSERT_C(result.IsSuccess(), result.GetIssues().ToString());
    }

    NKikimrReplication::TEvDescribeReplicationResult Describe() {
        auto request = MakeHolder<TEvController::TEvDescribeReplication>();
        ReplicationPathId.ToProto(request->Record.MutablePathId());
        auto result = Destination.Send<TEvController::TEvDescribeReplicationResult>(ControllerId, std::move(request));
        const auto& record = result->Get()->Record;
        UNIT_ASSERT_C(record.GetStatus() == NKikimrReplication::TEvDescribeReplicationResult::SUCCESS,
            record.ShortDebugString());
        return record;
    }

    // RebootTablet() waits for TEvBoot via the test dispatcher, which does not work with real threads
    void RebootController() {
        RebootDestinationTablet(ControllerId);
    }

    void RebootDestinationTablet(ui64 tabletId) {
        auto& runtime = Destination.GetRuntime();
        const auto generation = Generation(tabletId);
        ForwardToTablet(runtime, tabletId, Destination.GetSender(), new TEvents::TEvPoisonPill());
        for (int i = 0; i < 300 && Generation(tabletId) <= generation; ++i) {
            Sleep(TDuration::MilliSeconds(100));
        }
        UNIT_ASSERT_GT(Generation(tabletId), generation);
        InvalidateTabletResolverCache(runtime, tabletId);
    }

    ui64 DestinationSchemeShard() {
        return Destination.GetPathId("/Root").OwnerId;
    }

    // Proposes an ALTER of the replication and, if asked, waits for it when accepted.
    NKikimrScheme::EStatus AlterReplication(const NKikimrSchemeOp::TReplicationDescription& alter, bool wait = true) {
        namespace TEvSchemeShard = NSchemeShard::TEvSchemeShard;
        const ui64 schemeShard = DestinationSchemeShard();
        const ui64 txId = ++NextTxId;
        auto request = MakeHolder<TEvSchemeShard::TEvModifySchemeTransaction>(txId, schemeShard);
        auto& tx = *request->Record.AddTransaction();
        tx.SetOperationType(NKikimrSchemeOp::ESchemeOpAlterReplication);
        tx.SetWorkingDir("/Root");
        *tx.MutableAlterReplication() = alter;
        tx.MutableAlterReplication()->SetName("replication");

        auto& runtime = Destination.GetRuntime();
        const auto edge = runtime.AllocateEdgeActor();
        ForwardToTablet(runtime, schemeShard, edge, request.Release());
        auto result = runtime.GrabEdgeEvent<TEvSchemeShard::TEvModifySchemeTransactionResult>(edge);
        const auto status = result->Get()->Record.GetStatus();
        if (wait && status == NKikimrScheme::StatusAccepted) {
            ForwardToTablet(runtime, schemeShard, edge, new TEvSchemeShard::TEvNotifyTxCompletion(txId));
            runtime.GrabEdgeEvent<TEvSchemeShard::TEvNotifyTxCompletionResult>(edge);
        }
        return status;
    }

    // Source stream drops wait for permission while the limit is zero; Poke re-runs the queue.
    void SetDropStreamLimit(ui32 limit) {
        Destination.GetRuntime().GetAppData().ReplicationConfig.MutableSchemeOperationLimits()->SetInflightDropStreamLimit(limit);
    }

    void PokeDropStreamQueue() {
        ForwardToTablet(Destination.GetRuntime(), ControllerId, Destination.GetSender(), new TEvPrivate::TEvCancelDropStream());
    }

    // Source stream creates wait for permission while the limit is zero; Poke re-runs the queue.
    void SetCreateStreamLimit(ui32 limit) {
        Destination.GetRuntime().GetAppData().ReplicationConfig.MutableSchemeOperationLimits()->SetInflightCreateStreamLimit(limit);
    }

    void PokeCreateStreamQueue() {
        ForwardToTablet(Destination.GetRuntime(), ControllerId, Destination.GetSender(), new TEvPrivate::TEvCancelCreateStream());
    }

    // Schema barrier replies to workers wait at the service while held.
    void HoldSchemaChangeResult(bool hold) {
        SchemaChangeResultHeld->store(hold);
        if (!hold) {
            Destination.GetRuntime().Send(new IEventHandle(ServiceGate, Destination.GetSender(),
                new TEvents::TEvWakeup(TServiceGate::ReleaseSchemaResultsTag)));
        }
    }

    // Stops a worker behind the controller's back, as a node restart would; the controller boots it again.
    void RestartWorker(const TWorkerId& id) {
        auto ev = MakeHolder<TEvService::TEvStopWorker>();
        auto& controller = *ev->Record.MutableController();
        controller.SetTabletId(ControllerId);
        controller.SetGeneration(Generation(ControllerId));
        id.Serialize(*ev->Record.MutableWorker());
        Destination.GetRuntime().Send(new IEventHandle(ServiceGate, Destination.GetSender(), ev.Release()));
    }

    void HoldStopWorker(bool hold) {
        StopWorkerHeld->store(hold);
        if (!hold) {
            Destination.GetRuntime().Send(new IEventHandle(ServiceGate, Destination.GetSender(),
                new TEvents::TEvWakeup(TServiceGate::ReleaseTag)));
        }
    }

    bool WasWorkerStopped(const TWorkerId& id) {
        TGuard<TMutex> guard(StoppedWorkers->Lock);
        return StoppedWorkers->Workers.contains(id);
    }

    // Runs a MiniKQL program against the controller's local database.
    NKikimrMiniKQL::TResult LocalQuery(const TString& program) {
        NKikimrMiniKQL::TResult result;
        const auto status = NKikimr::LocalQuery(Destination.GetRuntime(), ControllerId, program, result);
        UNIT_ASSERT_VALUES_EQUAL(status, NKikimrProto::OK);
        return result;
    }

    ui64 GetReplicationId() {
        const auto result = LocalQuery(R"((
            (let range '('('Id (Null) (Void))))
            (return (AsList (SetResult 'R (SelectRange 'Replications range '('Id) '()))))
        ))");
        const auto& list = result.GetValue().GetStruct(0).GetOptional().GetStruct(0);
        UNIT_ASSERT_VALUES_EQUAL(list.ListSize(), 1);
        return list.GetList(0).GetStruct(0).GetOptional().GetUint64();
    }

private:
    void CreateReplication(bool schemaSync, const TString& srcRoot, const TString& endpoint) {
        namespace TEvSchemeShard = NSchemeShard::TEvSchemeShard;
        const ui64 schemeShard = Destination.GetPathId("/Root").OwnerId;
        const ui64 txId = 281474976715000;
        auto request = MakeHolder<TEvSchemeShard::TEvModifySchemeTransaction>(txId, schemeShard);
        auto& tx = *request->Record.AddTransaction();
        tx.SetOperationType(NKikimrSchemeOp::ESchemeOpCreateReplication);
        tx.SetWorkingDir("/Root");
        auto& desc = *tx.MutableReplication();
        desc.SetName("replication");
        *desc.MutableConfig() = MakeConfig(endpoint, schemaSync, srcRoot);

        auto& runtime = Destination.GetRuntime();
        const auto edge = runtime.AllocateEdgeActor();
        ForwardToTablet(runtime, schemeShard, edge, request.Release());
        auto result = runtime.GrabEdgeEvent<TEvSchemeShard::TEvModifySchemeTransactionResult>(edge);
        UNIT_ASSERT_VALUES_EQUAL_C(result->Get()->Record.GetStatus(), NKikimrScheme::StatusAccepted,
            result->Get()->Record.ShortDebugString());

        ForwardToTablet(runtime, schemeShard, edge, new TEvSchemeShard::TEvNotifyTxCompletion(txId));
        runtime.GrabEdgeEvent<TEvSchemeShard::TEvNotifyTxCompletionResult>(edge);
    }

    ui32 Generation(ui64 tabletId) {
        auto& runtime = Destination.GetRuntime();
        const auto edge = runtime.AllocateEdgeActor();
        runtime.Send(new IEventHandle(MakeStateStorageProxyID(), edge, new TEvStateStorage::TEvLookup(tabletId, 0)));
        const auto ev = runtime.GrabEdgeEvent<TEvStateStorage::TEvInfo>(edge);
        return ev && ev->Get()->Status == NKikimrProto::OK ? ev->Get()->CurrentGeneration : 0;
    }

public:
    TEnv Source;
    TEnv Destination;
    ui64 ControllerId = 0;
    TPathId ReplicationPathId;
    ui64 NextTxId = 281474976716000;
    std::shared_ptr<std::atomic<bool>> StopWorkerHeld = std::make_shared<std::atomic<bool>>(false);
    std::shared_ptr<std::atomic<bool>> SchemaChangeResultHeld = std::make_shared<std::atomic<bool>>(false);
    std::shared_ptr<TStopWorkerLog> StoppedWorkers = std::make_shared<TStopWorkerLog>();
    TActorId ServiceGate;
};

}
