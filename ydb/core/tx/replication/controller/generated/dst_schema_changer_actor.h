#pragma once

#include <ydb/core/protos/flat_tx_scheme.pb.h>
#include <ydb/core/tx/replication/controller/async_rpc/transport.h>
#include <ydb/core/tx/replication/controller/generated/schemeshard_client.h>
#include <ydb/core/tx/replication/controller/generated/tx_proxy_client.h>
#include <ydb/core/tx/replication/controller/private_events.h>
#include <ydb/library/actors/async/async.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/hfunc.h>
#include <ydb/library/services/services.pb.h>

#include <util/datetime/base.h>
#include <util/generic/deque.h>
#include <util/generic/string.h>
#include <util/generic/vector.h>
#include <util/generic/yexception.h>

#include <functional>
#include <utility>

namespace NKikimr::NReplication::NController::NGenerated {

struct TDstSchemaChangerControls {
    TDuration RetryInterval = TDuration::Seconds(10);
};

struct TDstSchemaChangerOutcome {
    ui64 TxId = 0;
    NKikimrScheme::EStatus Status = NKikimrScheme::StatusSuccess;
    TString Error;
    bool StoppedBeforeTableChange = false;
    TVector<TString> NotReplicatedIndexes;
};

class IDstSchemaChangerParent {
public:
    virtual ~IDstSchemaChangerParent() = default;

    virtual NActors::async<NAsyncRpc::TTransportResult<ui64>> PersistTxId(ui64 txId) = 0;
};

class TDstSchemaChangerParentClient final : public IDstSchemaChangerParent {
public:
    TDstSchemaChangerParentClient(NActors::TActorId parentId, ui64 replicationId, ui64 targetId)
        : ParentId(parentId)
        , ReplicationId(replicationId)
        , TargetId(targetId)
    {
    }

    NActors::async<NAsyncRpc::TTransportResult<ui64>> PersistTxId(ui64 txId) override {
        auto result = co_await NAsyncRpc::CallLocalActor<TEvPrivate::TEvSchemaChangeDstAlterTxIdSaved>(
            ParentId,
            MakeHolder<TEvPrivate::TEvSchemaChangeDstAlterTxId>(ReplicationId, TargetId, txId));
        if (const auto* saved = std::get_if<TEvPrivate::TEvSchemaChangeDstAlterTxIdSaved::TPtr>(&result)) {
            co_return (*saved)->Get()->TxId;
        }
        co_return NAsyncRpc::TDeliveryProblem{};
    }

private:
    const NActors::TActorId ParentId;
    const ui64 ReplicationId;
    const ui64 TargetId;
};

class TDstSchemaChangerParentMock final : public IDstSchemaChangerParent {
public:
    void PushPersistTxIdResult(NAsyncRpc::TTransportResult<ui64> result) {
        PersistResults.push_back(std::move(result));
    }

    const TVector<ui64>& GetPersistedTxIds() const {
        return RecordedTxIds;
    }

    NActors::async<NAsyncRpc::TTransportResult<ui64>> PersistTxId(ui64 txId) override {
        RecordedTxIds.push_back(txId);
        Y_ENSURE(!PersistResults.empty(), "Unexpected IDstSchemaChangerParent::PersistTxId call");
        auto next = std::move(PersistResults.front());
        PersistResults.pop_front();
        co_return next;
    }

private:
    TDeque<NAsyncRpc::TTransportResult<ui64>> PersistResults;
    TVector<ui64> RecordedTxIds;
};

struct TDstSchemaChangerContext {
    ITxProxyClient& TxProxy;
    ISchemeShardClient& SchemeShard;
    IDstSchemaChangerParent& Parent;
    TDstSchemaChangerControls Controls;
};

class TDstSchemaChangerActor final : public NActors::TActorBootstrapped<TDstSchemaChangerActor> {
public:
    using THandler = std::function<NActors::async<TDstSchemaChangerOutcome>(TDstSchemaChangerContext&)>;

    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::REPLICATION_CONTROLLER_DST_ALTERER;
    }

    TDstSchemaChangerActor(
        NActors::TActorId parentId,
        ui64 schemeShardId,
        ui64 replicationId,
        ui64 targetId,
        THandler handler,
        TDstSchemaChangerControls controls = {})
        : ParentId(parentId)
        , SchemeShardId(schemeShardId)
        , ReplicationId(replicationId)
        , TargetId(targetId)
        , Handler(std::move(handler))
        , Controls(controls)
        , ParentClient(parentId, replicationId, targetId)
    {
    }

    void Bootstrap() {
        Become(&TDstSchemaChangerActor::StateWork);
        ExecuteHandler();
    }

private:
    STATEFN(StateWork) {
        switch (ev->GetTypeRewrite()) {
            sFunc(NActors::TEvents::TEvPoison, HandlePoison);
        }
    }

    void HandlePoison() {
        PassAway();
    }

    void PassAway() override {
        SchemeShardClient.Unlink(SchemeShardId);
        NActors::TActorBootstrapped<TDstSchemaChangerActor>::PassAway();
    }

    void ExecuteHandler() {
        TDstSchemaChangerContext context{
            .TxProxy = TxProxyClient,
            .SchemeShard = SchemeShardClient,
            .Parent = ParentClient,
            .Controls = Controls,
        };

        auto outcome = co_await Handler(context);
        auto reply = MakeHolder<TEvPrivate::TEvSchemaChangeDstAlterResult>(
            ReplicationId,
            TargetId,
            outcome.TxId,
            outcome.Status,
            outcome.Error);
        reply->StoppedBeforeTableChange = outcome.StoppedBeforeTableChange;
        reply->NotReplicatedIndexes = std::move(outcome.NotReplicatedIndexes);
        Send(ParentId, reply.Release());
        PassAway();
    }

    const NActors::TActorId ParentId;
    const ui64 SchemeShardId;
    const ui64 ReplicationId;
    const ui64 TargetId;
    THandler Handler;
    const TDstSchemaChangerControls Controls;
    TTxProxyClient TxProxyClient;
    TSchemeShardClient SchemeShardClient;
    TDstSchemaChangerParentClient ParentClient;
};

}
