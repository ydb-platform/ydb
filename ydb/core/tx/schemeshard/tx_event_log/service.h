#pragma once

#include "model.h"
#include "repository.h"

#include <ydb/core/control/lib/immediate_control_board_impl.h>
#include <ydb/core/protos/flat_tx_scheme.pb.h>
#include <ydb/core/tx/schemeshard/schemeshard.h>
#include <ydb/core/tx/schemeshard/schemeshard_identificators.h>

#include <ydb/library/actors/core/actor.h>

#include <util/datetime/base.h>
#include <util/generic/vector.h>

#include <optional>

namespace NKikimr::NIceDb {
    class TNiceDb;
}

namespace NKikimr::NSchemeShard {

class TSchemeShard;
struct TTxState;

struct TTxEventLogControls {
    TControlWrapper MaxEntries;
    TControlWrapper MaxBatchSize;
    TControlWrapper ReadEnabled;
    TControlWrapper ReadIntervalDelayMs;

    TTxEventLogControls();
    void Register(TIntrusivePtr<NKikimr::TControlBoard>& icb);
    TTxEventLogSettings Snapshot() const;
};

class TTxEventLogService {
public:
    TTxEventLogService(
        TSchemeShard& self,
        TTxEventLog log,
        const TTxEventLogRepository& repository,
        const TTxEventLogControls& controls);

    std::optional<NKikimrScheme::TTxEvent> RegisterTxEvent(
        NIceDb::TNiceDb& db,
        TTxId txId,
        const TTxState& txState,
        TInstant now);

    void SkipTxEvent(NIceDb::TNiceDb& db);

    void PublishTxEvents(
        const TVector<NKikimrScheme::TTxEvent>& events,
        const NActors::TActorContext& ctx);

    void ReadEventBatch(
        TEvSchemeShard::TEvReadTxEvents::TPtr& ev,
        const NActors::TActorContext& ctx);

    void StartStaleEventsCleanup(const NActors::TActorContext& ctx);

    void DisconnectPipe(const NActors::TActorId& pipeServerId);

private:
    struct TWaitingReader {
        NActors::TActorId ActorId;
        NActors::TActorId PipeServerId;
        ui64 Cookie = 0;
    };

    struct TTxReadEventBatch;
    struct TTxDeleteStaleEvents;

    void ReleaseReplacedReader(const NActors::TActorId& newReader, const NActors::TActorContext& ctx);
    ui64 ComputeThrottleDelayMs(TInstant now, const TTxEventLogSettings& settings) const;
    void SendOverloaded(
        const NActors::TActorId& recipient,
        ui64 cookie,
        ui64 retryAfterMs,
        const NActors::TActorContext& ctx) const;
    void SendBatch(
        const NActors::TActorId& recipient,
        ui64 cookie,
        NKikimrScheme::TEvTxEventsBatch::EStatus status,
        TVector<NKikimrScheme::TTxEvent> events,
        ui64 startSeqNo,
        ui64 endSeqNo,
        ui64 retryAfterMs,
        const NActors::TActorContext& ctx) const;

    TSchemeShard& Self;
    TTxEventLog Log;
    const TTxEventLogRepository& Repository;
    const TTxEventLogControls& Controls;
    std::optional<TWaitingReader> WaitingReader;
    TInstant LastReadAt;
    NActors::TActorId InFlightReadPipeServerId;
    bool InFlightReadDisconnected = false;
    bool ReadInFlight = false;
    bool CleanupPending = false;
    bool CleanupInFlight = false;
};

}
