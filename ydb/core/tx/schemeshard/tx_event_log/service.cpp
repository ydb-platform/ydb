#include "service.h"

#include <ydb/core/protos/counters_schemeshard.pb.h>
#include <ydb/core/tablet_flat/flat_cxx_database.h>
#include <ydb/core/tablet_flat/tablet_flat_executed.h>
#include <ydb/core/tx/schemeshard/schemeshard_impl.h>
#include <ydb/core/tx/schemeshard/schemeshard_path.h>
#include <ydb/core/tx/schemeshard/schemeshard_tx_infly.h>

#include <ydb/library/actors/core/log.h>

#include <algorithm>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::FLAT_TX_SCHEMESHARD

namespace NKikimr::NSchemeShard {

namespace {

NActors::TActorId ExtractPipeServerId(const NActors::TActorId& recipient, const NActors::TActorId& selfId) {
    return recipient != selfId ? recipient : NActors::TActorId();
}

void FillTxEventPath(
    const TPathId& pathId,
    TSchemeShard& schemeShard,
    NKikimrScheme::TTxEventPath& out)
{
    pathId.ToProto(out.MutablePathId());
    if (!schemeShard.PathsById.contains(pathId)) {
        return;
    }

    const TPath path = TPath::Init(pathId, &schemeShard);
    out.SetPath(path.PathString());
    out.SetVersion(schemeShard.GetPathVersion(path).GetGeneralVersion());
    if (path.Base()
        && !path.Base()->IsRoot()
        && path.Base()->ParentPathId != InvalidPathId
        && schemeShard.PathsById.contains(path.Base()->ParentPathId))
    {
        out.SetParentPathType(schemeShard.PathsById.at(path.Base()->ParentPathId)->PathType);
    }
}

NKikimrScheme::TTxEvent BuildTxEvent(
    TTxId txId,
    const TTxState& txState,
    TInstant now,
    TSchemeShard& schemeShard)
{
    NKikimrScheme::TTxEvent event;
    event.SetTxId(ui64(txId));
    if (txState.PlanStep != InvalidStepId) {
        event.SetPlanStep(ui64(txState.PlanStep));
    }
    event.SetTxType(static_cast<ui32>(txState.TxType));
    event.SetCreatedAtUs(now.MicroSeconds());
    if (txState.TargetPathId != InvalidPathId) {
        FillTxEventPath(txState.TargetPathId, schemeShard, *event.MutableTarget());
    }
    if (txState.SourcePathId != InvalidPathId) {
        FillTxEventPath(txState.SourcePathId, schemeShard, *event.MutableSource());
    }
    return event;
}

}

TTxEventLogControls::TTxEventLogControls()
    : MaxEntries(100000, 1, 1000000)
    , MaxBatchSize(1000, 1, 10000)
    , ReadEnabled(1, 0, 1)
    , ReadIntervalDelayMs(0, 0, 60000)
{
}

void TTxEventLogControls::Register(TIntrusivePtr<NKikimr::TControlBoard>& icb) {
    TControlBoard::RegisterSharedControl(MaxEntries, icb->SchemeShardControls.TxEventLogMaxEntries);
    TControlBoard::RegisterSharedControl(MaxBatchSize, icb->SchemeShardControls.TxEventLogMaxBatchSize);
    TControlBoard::RegisterSharedControl(ReadEnabled, icb->SchemeShardControls.TxEventLogReadEnabled);
    TControlBoard::RegisterSharedControl(ReadIntervalDelayMs, icb->SchemeShardControls.TxEventLogReadIntervalDelayMs);
}

TTxEventLogSettings TTxEventLogControls::Snapshot() const {
    TTxEventLogSettings settings;
    settings.MaxEntries = static_cast<ui64>(static_cast<i64>(MaxEntries));
    settings.MaxBatchSize = static_cast<ui64>(static_cast<i64>(MaxBatchSize));
    settings.ReadEnabled = static_cast<i64>(ReadEnabled) != 0;
    settings.ReadIntervalDelay = TDuration::MilliSeconds(
        static_cast<ui64>(static_cast<i64>(ReadIntervalDelayMs)));
    return settings;
}

struct TTxEventLogService::TTxReadEventBatch : public NTabletFlatExecutor::TTransactionBase<TSchemeShard> {
    TTxEventLogService& Service;
    TEvSchemeShard::TEvReadTxEvents::TPtr Event;
    ui64 BatchSize = 0;
    TVector<NKikimrScheme::TTxEvent> Events;
    ui64 StartSeqNo = 1;
    ui64 EndSeqNo = 1;
    bool NeedsResync = false;
    bool ShouldWait = false;

    TTxReadEventBatch(
        TSchemeShard* self,
        TTxEventLogService& service,
        TEvSchemeShard::TEvReadTxEvents::TPtr ev,
        ui64 batchSize)
        : TBase(self)
        , Service(service)
        , Event(std::move(ev))
        , BatchSize(batchSize)
    {
    }

    TTxType GetTxType() const override {
        return TXTYPE_READ_TX_EVENTS;
    }

    bool Execute(NTabletFlatExecutor::TTransactionContext& txc, const TActorContext&) override {
        const auto& request = Event->Get()->Record;
        const ui64 confirmedSeqNo = request.GetConfirmedSeqNo();
        const ui64 fromSeqNo = request.GetFromSeqNo() > 0
            ? request.GetFromSeqNo()
            : std::max(Service.Log.GetStartSeqNo(), confirmedSeqNo + 1);

        NeedsResync = Service.Log.IsOverflowed()
            || (Service.Log.IsResyncRequired() && !request.GetResyncCompleted())
            || fromSeqNo < Service.Log.GetStartSeqNo()
            || fromSeqNo > Service.Log.GetEndSeqNo()
            || fromSeqNo <= confirmedSeqNo;
        ShouldWait = !NeedsResync && fromSeqNo == Service.Log.GetEndSeqNo();
        Events.clear();

        NIceDb::TNiceDb db(txc.DB);
        if (!NeedsResync && !ShouldWait) {
            auto readResult = Service.Repository.ReadEventBatch(db, fromSeqNo, BatchSize);
            if (!readResult.Ready) {
                return false;
            }
            Events = std::move(readResult.Events);
        }

        const auto settings = Service.Controls.Snapshot();
        Service.Log.Activate();
        if (Service.Log.IsOverflowed()) {
            Service.Log = TTxEventLog::OpenFromSeqNo(Service.Log.GetEndSeqNo());
            Service.Repository.SaveLogChanges(db, Service.Log);
        } else {
            if (!NeedsResync) {
                Service.Log.CompleteResync();
            } else if (fromSeqNo > Service.Log.GetEndSeqNo()) {
                Service.Log.RequireResync();
            }
            const ui64 prevStart = Service.Log.GetStartSeqNo();
            Service.Log.ConfirmSentUpTo(confirmedSeqNo, settings);
            if (Service.Log.GetStartSeqNo() - prevStart > settings.MaxBatchSize) {
                Service.CleanupPending = true;
            }
            Service.Repository.SaveLogChanges(db, Service.Log);
        }

        if (NeedsResync) {
            Service.Log.ReportResyncPosition();
        }
        StartSeqNo = Service.Log.GetStartSeqNo();
        EndSeqNo = Service.Log.GetEndSeqNo();
        return true;
    }

    void Complete(const TActorContext& ctx) override {
        Service.ReadInFlight = false;
        Service.InFlightReadPipeServerId = {};

        if (Service.InFlightReadDisconnected) {
            Service.InFlightReadDisconnected = false;
            Service.StartStaleEventsCleanup(ctx);
            return;
        }

        const TActorId pipeServerId = ExtractPipeServerId(Event->Recipient, Self->SelfId());
        Service.ReleaseReplacedReader(Event->Sender, ctx);
        if (ShouldWait) {
            Service.WaitingReader = TWaitingReader{Event->Sender, pipeServerId, Event->Cookie};
        } else {
            Service.WaitingReader.reset();
            Service.LastReadAt = ctx.Now();
            const auto status = NeedsResync
                ? NKikimrScheme::TEvTxEventsBatch::STATUS_RESYNC_REQUIRED
                : NKikimrScheme::TEvTxEventsBatch::STATUS_OK;
            if (NeedsResync) {
                YDB_LOG_INFO_CTX(ctx, "Tx event log requires resync",
                    {"tabletId", Self->TabletID()},
                    {"fromSeqNo", Event->Get()->Record.GetFromSeqNo()},
                    {"startSeqNo", StartSeqNo},
                    {"endSeqNo", EndSeqNo},
                );
            }
            Service.SendBatch(
                Event->Sender,
                Event->Cookie,
                status,
                std::move(Events),
                StartSeqNo,
                EndSeqNo,
                0,
                ctx);
        }

        Service.StartStaleEventsCleanup(ctx);
    }
};

struct TTxEventLogService::TTxDeleteStaleEvents : public NTabletFlatExecutor::TTransactionBase<TSchemeShard> {
    TTxEventLogService& Service;
    bool HasMore = false;

    TTxDeleteStaleEvents(TSchemeShard* self, TTxEventLogService& service)
        : TBase(self)
        , Service(service)
    {
    }

    TTxType GetTxType() const override {
        return TXTYPE_PURGE_TX_EVENTS;
    }

    bool Execute(NTabletFlatExecutor::TTransactionContext& txc, const TActorContext&) override {
        NIceDb::TNiceDb db(txc.DB);
        const auto settings = Service.Controls.Snapshot();
        const auto status = Service.Repository.DeleteStaleEventsBatch(db, Service.Log, settings.MaxBatchSize);
        if (status == EDeleteBatchStatus::PageFault) {
            return false;
        }
        HasMore = status == EDeleteBatchStatus::HasMore;
        return true;
    }

    void Complete(const TActorContext& ctx) override {
        Service.CleanupInFlight = false;
        Service.CleanupPending = HasMore;
        Service.StartStaleEventsCleanup(ctx);
    }
};

TTxEventLogService::TTxEventLogService(
    TSchemeShard& self,
    TTxEventLog log,
    const TTxEventLogRepository& repository,
    const TTxEventLogControls& controls)
    : Self(self)
    , Log(std::move(log))
    , Repository(repository)
    , Controls(controls)
    , CleanupPending(Log.GetStartSeqNo() > 1)
{
}

std::optional<NKikimrScheme::TTxEvent> TTxEventLogService::RegisterTxEvent(
    NIceDb::TNiceDb& db,
    TTxId txId,
    const TTxState& txState,
    TInstant now)
{
    const bool wasOverflowed = Log.IsOverflowed();
    auto event = Log.RegisterTxEvent(BuildTxEvent(txId, txState, now, Self), Controls.Snapshot());
    Repository.SaveLogChanges(db, Log);
    if (!wasOverflowed && Log.IsOverflowed()) {
        CleanupPending = true;
    }
    return event;
}

void TTxEventLogService::SkipTxEvent(NIceDb::TNiceDb& db) {
    if (Log.SkipTxEvent()) {
        Repository.SaveLogChanges(db, Log);
        CleanupPending = true;
    }
}

void TTxEventLogService::PublishTxEvents(
    const TVector<NKikimrScheme::TTxEvent>& events,
    const NActors::TActorContext& ctx)
{
    if (!WaitingReader || events.empty()) {
        return;
    }

    const TWaitingReader reader = *WaitingReader;
    WaitingReader.reset();

    if (!Controls.Snapshot().ReadEnabled) {
        SendOverloaded(reader.ActorId, reader.Cookie, 0, ctx);
        return;
    }

    LastReadAt = ctx.Now();
    if (Log.IsResyncRequired()) {
        Log.ReportResyncPosition();
        SendBatch(
            reader.ActorId,
            reader.Cookie,
            NKikimrScheme::TEvTxEventsBatch::STATUS_RESYNC_REQUIRED,
            {},
            Log.GetStartSeqNo(),
            Log.GetEndSeqNo(),
            0,
            ctx);
        return;
    }

    SendBatch(
        reader.ActorId,
        reader.Cookie,
        NKikimrScheme::TEvTxEventsBatch::STATUS_OK,
        events,
        Log.GetStartSeqNo(),
        events.back().GetSeqNo() + 1,
        0,
        ctx);
}

void TTxEventLogService::ReadEventBatch(
    TEvSchemeShard::TEvReadTxEvents::TPtr& ev,
    const NActors::TActorContext& ctx)
{
    const auto settings = Controls.Snapshot();
    if (ReadInFlight || !settings.ReadEnabled) {
        SendOverloaded(ev->Sender, ev->Cookie, 0, ctx);
        return;
    }

    if (const ui64 retryAfterMs = ComputeThrottleDelayMs(ctx.Now(), settings); retryAfterMs > 0) {
        SendOverloaded(ev->Sender, ev->Cookie, retryAfterMs, ctx);
        return;
    }

    const ui64 requestedBatch = ev->Get()->Record.GetMaxBatchSize();
    const ui64 batchSize = requestedBatch > 0
        ? std::min(requestedBatch, settings.MaxBatchSize)
        : settings.MaxBatchSize;

    ReadInFlight = true;
    InFlightReadPipeServerId = ExtractPipeServerId(ev->Recipient, Self.SelfId());
    InFlightReadDisconnected = false;
    Self.Execute(new TTxReadEventBatch(&Self, *this, std::move(ev), batchSize), ctx);
}

void TTxEventLogService::StartStaleEventsCleanup(const NActors::TActorContext& ctx) {
    if (!CleanupPending || CleanupInFlight || !Controls.Snapshot().ReadEnabled) {
        return;
    }
    CleanupInFlight = true;
    Self.Execute(new TTxDeleteStaleEvents(&Self, *this), ctx);
}

void TTxEventLogService::ReleaseReplacedReader(
    const NActors::TActorId& newReader,
    const NActors::TActorContext& ctx)
{
    if (WaitingReader && WaitingReader->ActorId != newReader) {
        SendOverloaded(WaitingReader->ActorId, WaitingReader->Cookie, 0, ctx);
        WaitingReader.reset();
    }
}

void TTxEventLogService::DisconnectPipe(const NActors::TActorId& pipeServerId) {
    if (ReadInFlight && InFlightReadPipeServerId && InFlightReadPipeServerId == pipeServerId) {
        InFlightReadDisconnected = true;
    }
    if (WaitingReader && WaitingReader->PipeServerId && WaitingReader->PipeServerId == pipeServerId) {
        WaitingReader.reset();
    }
}

ui64 TTxEventLogService::ComputeThrottleDelayMs(
    TInstant now,
    const TTxEventLogSettings& settings) const
{
    if (settings.ReadIntervalDelay == TDuration::Zero() || LastReadAt == TInstant::Zero() || now < LastReadAt) {
        return 0;
    }
    const TDuration elapsed = now - LastReadAt;
    if (elapsed >= settings.ReadIntervalDelay) {
        return 0;
    }
    return std::max<ui64>(1, (settings.ReadIntervalDelay - elapsed).MilliSeconds());
}

void TTxEventLogService::SendOverloaded(
    const NActors::TActorId& recipient,
    ui64 cookie,
    ui64 retryAfterMs,
    const NActors::TActorContext& ctx) const
{
    SendBatch(
        recipient,
        cookie,
        NKikimrScheme::TEvTxEventsBatch::STATUS_OVERLOADED,
        {},
        Log.GetStartSeqNo(),
        Log.GetEndSeqNo(),
        retryAfterMs,
        ctx);
}

void TTxEventLogService::SendBatch(
    const NActors::TActorId& recipient,
    ui64 cookie,
    NKikimrScheme::TEvTxEventsBatch::EStatus status,
    TVector<NKikimrScheme::TTxEvent> events,
    ui64 startSeqNo,
    ui64 endSeqNo,
    ui64 retryAfterMs,
    const NActors::TActorContext& ctx) const
{
    auto response = MakeHolder<TEvSchemeShard::TEvTxEventsBatch>();
    response->Record.SetStatus(status);
    response->Record.SetStartSeqNo(startSeqNo);
    response->Record.SetEndSeqNo(endSeqNo);
    if (retryAfterMs > 0) {
        response->Record.SetRetryAfterMs(retryAfterMs);
    }
    for (auto& event : events) {
        *response->Record.AddItems() = std::move(event);
    }
    ctx.Send(recipient, response.Release(), 0, cookie);
}

}

#undef YDB_LOG_THIS_FILE_COMPONENT
