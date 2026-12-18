#pragma once

#include "outbox.h"

#include <ydb/core/protos/flat_tx_scheme.pb.h>
#include <ydb/core/tx/schemeshard/schemeshard.h>
#include <ydb/core/tx/schemeshard/schemeshard_identificators.h>

#include <ydb/library/actors/core/actor.h>

#include <util/datetime/base.h>
#include <util/generic/hash.h>
#include <util/generic/vector.h>

#include <optional>

namespace NKikimr::NIceDb {
    class TNiceDb;
}

namespace NKikimr::NSchemeShard {

class TSchemeShard;
struct TTxState;

class TTxCompletionService {
public:
    explicit TTxCompletionService(TSchemeShard& self);

    bool Load(NIceDb::TNiceDb& db);
    void Clear();

    NKikimrScheme::TCompletedTx RegisterTxCompletion(
        NIceDb::TNiceDb& db,
        TTxId txId,
        const TTxState& txState,
        TInstant now);

    void PushBatch(
        const TVector<NKikimrScheme::TCompletedTx>& records,
        const NActors::TActorContext& ctx);

    void Subscribe(
        TEvSchemeShard::TEvSubscribeTxCompletions::TPtr& ev,
        const NActors::TActorContext& ctx);

    void ConfirmBatch(
        TEvSchemeShard::TEvAckTxCompletions::TPtr& ev,
        const NActors::TActorContext& ctx);

    void DisconnectSubscriber(const NActors::TActorId& pipeServerId);

private:
    struct TSubscriber {
        NActors::TActorId ActorId;
        NActors::TActorId PipeServerId;
        ui64 Cookie = 0;
    };

    struct TTxSubscribe;
    struct TTxConfirmBatch;

    TSchemeShard& Self;
    TTxCompletionOutbox Outbox;
    std::optional<TSubscriber> Subscriber;
    THashMap<NActors::TActorId, ui32> PendingSubscribePipes;
};

}
