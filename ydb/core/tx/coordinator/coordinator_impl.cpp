#include "coordinator_impl.h"
#include "coordinator_state.h"
#include <ydb/core/control/lib/immediate_control_board_impl.h>
#include <ydb/core/engine/minikql/flat_local_tx_factory.h>
#include <ydb/core/tablet/tablet_counters_protobuf.h>
#include <ydb/core/tablet/tablet_counters_aggregator.h>
#include <ydb/library/actors/core/log.h>
#include <ydb/core/base/appdata.h>
#include <ydb/core/base/counters.h>
#include <ydb/library/services/services.pb.h>
#include <ydb/core/tx/tx.h>

#include <library/cpp/time_provider/time_provider.h>
#include <ydb/library/actors/core/monotonic_provider.h>
#include <ydb/library/actors/interconnect/interconnect.h>

#define YDB_LOG_THIS_FILE_COMPONENT NKikimrServices::TX_COORDINATOR

namespace NKikimr {
namespace NFlatTxCoordinator {

// When we need to plan a step far in the future don't schedule timer for more
// that this timeout. This is useful when coordinator starts on a node with
// incorrect wallclock time lagging in the past, and we expect eventual
// intervention where time actually jumps forward.
static constexpr TDuration MaxPlanTickDelay = TDuration::Seconds(30);

static void SendTransactionStatus(const TActorId &proxy, TEvTxProxy::TEvProposeTransactionStatus::EStatus status,
        ui64 txid, ui64 stepId, const TActorContext &ctx, ui64 tabletId) {
    YDB_LOG_DEBUG_CTX(ctx, "SEND to proxy",
        {"tablet", tabletId},
        {"txid", txid},
        {"step", stepId},
        {"status", status},
        {"proxy", proxy},
        {"marker", "C1"});
    ctx.Send(proxy, new TEvTxProxy::TEvProposeTransactionStatus(status, txid, stepId));
}

static TTransactionProposal MakeTransactionProposal(TEvTxProxy::TEvProposeTransaction::TPtr &ev, ::NMonitoring::TDynamicCounters::TCounterPtr &counter) {
    const TActorId &sender = ev->Sender;
    const NKikimrTx::TEvProposeTransaction &record = ev->Get()->Record;

    const NKikimrTx::TProxyTransaction &txrec = record.GetTransaction();
    const ui64 txId = txrec.HasTxId() ? txrec.GetTxId() : 0;
    const ui64 minStep = txrec.HasMinStep() ? txrec.GetMinStep() : 0;
    const ui64 maxStep = txrec.HasMaxStep() ? txrec.GetMaxStep() : Max<ui64>();
    const bool ignoreLowDiskSpace = txrec.GetIgnoreLowDiskSpace();

    TTransactionProposal proposal(sender, txId, minStep, maxStep, txrec.GetFlags(), ignoreLowDiskSpace);
    proposal.AffectedSet.resize(txrec.AffectedSetSize());
    for (ui32 i = 0, e = txrec.AffectedSetSize(); i != e; ++i) {
        const auto &x = txrec.GetAffectedSet(i);
        auto &s = proposal.AffectedSet[i];
        s.TabletId = x.GetTabletId();

        Y_ASSERT(x.GetFlags() > 0 && x.GetFlags() <= 3);
        s.AffectedFlags = x.GetFlags();
    }

    if (ev->TraceId && ev->TraceId.GetVerbosity() >= 11) {
        proposal.Trace = std::make_shared<TCoordinatorPlanTrace>(NWilson::TTraceId(ev->TraceId));
        auto& span = proposal.Trace->Span;
        span.Attribute("ydb.tx_id", static_cast<i64>(proposal.TxId));
        span.Attribute("ydb.plan.min_step", static_cast<i64>(proposal.MinStep));
        span.Attribute("ydb.plan.max_step", static_cast<i64>(proposal.MaxStep));
        span.Attribute("ydb.plan.participant_count", static_cast<i64>(proposal.AffectedSet.size()));
        NWilson::TArrayValue participants;
        for (const auto& participant : proposal.AffectedSet) {
            if (participants.size() == 32) { break; }
            NWilson::TKeyValueList item;
            item["tablet_id"] = static_cast<i64>(participant.TabletId);
            item["affected_flags"] = static_cast<i64>(participant.AffectedFlags);
            // Coordinator flags describe read/write effects, not base/index roles.
            item["table_role_known"] = false;
            participants.push_back(std::move(item));
        }
        span.Attribute("ydb.plan.participants_truncated", proposal.AffectedSet.size() > participants.size());
        span.Attribute("ydb.plan.participants", std::move(participants));
        proposal.Trace->Event("proposal received");
    }
    counter->Inc();
    return proposal;
}

TTxCoordinator::TTxCoordinator(TTabletStorageInfo *info, const TActorId &tablet)
    : TTabletActor(&TThis::StateInit)
    , TTabletExecutedFlat(info, tablet, new NMiniKQL::TMiniKQLFactory)
    , EnableLeaderLeases(1, 0, 1)
    , MinLeaderLeaseDurationUs(250000, 1000, 5000000)
    , VolatilePlanLeaseMs(250, 0, 10000)
    , PlanAheadTimeShiftMs(50, 0, 86400000)
    , MinPlanResolutionMs(0, 0, 1000)
#ifdef COORDINATOR_LOG_TO_FILE
    , DebugName(Sprintf("/tmp/coordinator_db_log_%" PRIu64 ".%" PRIi32 ".%" PRIu64 ".gz", TabletID(), getpid(), tablet.LocalId()))
    , DebugLogFile(DebugName)
    , DebugLog(&DebugLogFile, ZLib::GZip, 1)
#endif
{
#ifdef COORDINATOR_LOG_TO_FILE
    // HACK
    Cerr << "Coordinator LOG will be dumped to " << DebugName << Endl;
#endif

    MonCounters.CurrentTxInFly = 0;
    TabletCountersPtr.Reset(new TProtobufTabletCounters<
        ESimpleCounters_descriptor,
        ECumulativeCounters_descriptor,
        EPercentileCounters_descriptor,
        ETxTypes_descriptor
    >());
    TabletCounters = TabletCountersPtr.Get();
}

TTxCoordinator::~TTxCoordinator() {
    if (auto* state = std::exchange(CoordinatorStateActor, nullptr)) {
        state->OnTabletDestroyed();
    }
}

void TTxCoordinator::Die(const TActorContext &ctx) {
    UnsubscribeFromSiblings();

    if (ReadStepSubscriptionManager) {
        ctx.Send(ReadStepSubscriptionManager, new TEvents::TEvPoison);
        ReadStepSubscriptionManager = { };
    }

    if (RestoreProcessingParamsActor) {
        ctx.Send(RestoreProcessingParamsActor, new TEvents::TEvPoison);
        RestoreProcessingParamsActor = { };
    }

    if (RestoreStateActorId) {
        ctx.Send(RestoreStateActorId, new TEvents::TEvPoison);
        RestoreStateActorId = { };
    }

    for (TMediatorsIndex::iterator it = Mediators.begin(), end = Mediators.end(); it != end; ++it) {
        TMediator &x = it->second;
        ctx.Send(x.QueueActor, new TEvents::TEvPoisonPill());
    }
    Mediators.clear();

    if (MonCounters.CurrentTxInFly && MonCounters.TxInFly)
        *MonCounters.TxInFly -= MonCounters.CurrentTxInFly;

    if (auto* state = std::exchange(CoordinatorStateActor, nullptr)) {
        state->OnTabletDead();
    }

    return TActor::Die(ctx);
}

void TTxCoordinator::PlanTx(TTransactionProposal &&proposal, const TActorContext &ctx) {
    proposal.AcceptMoment = ctx.Now();
    if (proposal.Trace) {
        proposal.Trace->Span.Attribute("ydb.coordinator_id", static_cast<i64>(TabletID()));
        proposal.Trace->Span.Attribute("ydb.coordinator_generation_at_request", static_cast<i64>(Executor()->Generation()));
        proposal.Trace->Event("planning entered");
    }
    MonCounters.PlanTxCalls->Inc();

    if (proposal.MaxStep <= VolatileState.LastPlanned) {
        MonCounters.PlanTxOutdated->Inc();
        if (proposal.Trace) { proposal.Trace->Finish("proposal_outdated"); }
        return SendTransactionStatus(proposal.Proxy
                                     , TEvTxProxy::TEvProposeTransactionStatus::EStatus::StatusOutdated
                                     , proposal.TxId, 0, ctx, TabletID());
    }

    if (Stopping) {
        if (proposal.Trace) { proposal.Trace->Finish("coordinator_stopping"); }
        return SendTransactionStatus(proposal.Proxy,
                TEvTxProxy::TEvProposeTransactionStatus::EStatus::StatusRestarting,
                proposal.TxId, 0, ctx, TabletID());
    }

    // Volatile transactions are not persistent and planned as soon as possible
    ui64 volatileLeaseMs = VolatilePlanLeaseMs;
    bool volatilePlan = volatileLeaseMs > 0 && proposal.HasVolatileFlag();

    // The minimum step we can plan is the next step
    const ui64 minPlanStep = VolatileState.LastPlanned + 1;

    // We would prefer planning to the next aligned plan step
    ui64 planStep = AlignPlanStep(minPlanStep, volatilePlan);

    if (planStep < proposal.MinStep) {
        // We need a step that is further into the future
        planStep = AlignPlanStep(proposal.MinStep, volatilePlan);
    }
    if (planStep >= proposal.MaxStep) {
        // The preferred step is too late, try using an earlier time
        planStep = Max(minPlanStep, proposal.MaxStep - 1);
    }

    if (planStep >= proposal.MaxStep) {
        MonCounters.PlanTxOutdated->Inc();
        if (proposal.Trace) { proposal.Trace->Finish("proposal_outdated"); }
        return SendTransactionStatus(proposal.Proxy,
            TEvTxProxy::TEvProposeTransactionStatus::EStatus::StatusOutdated, proposal.TxId, 0, ctx, TabletID());
    }

    if (proposal.Trace) {
        proposal.Trace->Span.Attribute("ydb.plan.accepted_step", static_cast<i64>(planStep));
        proposal.Trace->Span.Attribute("ydb.plan.volatile_requested", volatilePlan);
        proposal.Trace->Event("proposal accepted and queued");
    }
    MonCounters.PlanTxAccepted->Inc();
    SendTransactionStatus(proposal.Proxy, TEvTxProxy::TEvProposeTransactionStatus::EStatus::StatusAccepted,
        proposal.TxId, planStep, ctx, TabletID());

    TQueueType::TSlot &planSlot = VolatileState.Queue.LowSlot(planStep);
    planSlot.push_back(std::move(proposal));

    // Wait for the specified step even when not aligned
    SchedulePlanTickExact(planStep);
}

void TTxCoordinator::Handle(TEvTxProxy::TEvProposeTransaction::TPtr &ev, const TActorContext &ctx) {
    TTransactionProposal proposal = MakeTransactionProposal(ev, MonCounters.TxIn);
    YDB_LOG_DEBUG_CTX(ctx, "HANDLE EvProposeTransaction",
        {"tablet", TabletID()},
        {"txid", proposal.TxId},
        {"marker", "C0"});
    PlanTx(std::move(proposal), ctx);
}

void TTxCoordinator::HandleEnqueue(TEvTxProxy::TEvProposeTransaction::TPtr &ev, const TActorContext &ctx) {
    TryInitMonCounters(ctx);

    TTransactionProposal proposal = MakeTransactionProposal(ev, MonCounters.TxIn);
    YDB_LOG_DEBUG_CTX(ctx, "HANDLE Enqueue EvProposeTransaction",
        {"tablet", TabletID()},
        {"txid", proposal.TxId});

    if (Y_UNLIKELY(Stopping)) {
        if (proposal.Trace) { proposal.Trace->Finish("coordinator_stopping"); }
        return SendTransactionStatus(proposal.Proxy,
                TEvTxProxy::TEvProposeTransactionStatus::EStatus::StatusRestarting,
                proposal.TxId, 0, ctx, TabletID());
    }

    if (proposal.Trace) { proposal.Trace->Event("proposal queued while initializing"); }
    if (!VolatileState.Queue.Unsorted)
        VolatileState.Queue.Unsorted.emplace();

    VolatileState.Queue.Unsorted->push_back(std::move(proposal));
}

bool TTxCoordinator::AllowReducedPlanResolution() const {
    return (
        !VolatileState.Queue.Unsorted &&
        VolatileState.LastEmptyStep &&
        VolatileState.LastEmptyStep == VolatileState.LastPlanned &&
        VolatileState.LastAcquired < VolatileState.LastEmptyStep &&
        Config.Coordinators.size() > 0 &&
        SiblingsConfirmed == Siblings.size());
}

void TTxCoordinator::SchedulePlanTick() {
    const ui64 minResolution = MinPlanResolutionMs;
    const ui64 resolution = Max(minResolution, Config.Resolution);
    const ui64 timeShiftMs = PlanAheadTimeShiftMs;
    const TInstant now = TAppData::TimeProvider->Now() + TDuration::MilliSeconds(timeShiftMs);
    const TMonotonic monotonic = AppData()->MonotonicTimeProvider->Now();

    // Step corresponding to current time
    ui64 current = now.MilliSeconds();

    // Next minimum step we would like to have
    ui64 next = (VolatileState.LastPlanned + 1 + resolution - 1) / resolution * resolution;

    if (AllowReducedPlanResolution()) {
        // We want to tick with reduced resolution when all siblings are confirmed
        ui64 reducedResolution = Max(minResolution, Config.ReducedResolution);
        ui64 reduced = (VolatileState.LastPlanned + 1 + reducedResolution - 1) / reducedResolution * reducedResolution;
        // Include transactions waiting in the queue, so we don't sleep for seconds when the next tx is in 10ms
        ui64 minWaiting = (VolatileState.Queue.MinLowSlot() + resolution - 1) / resolution * resolution;
        if (minWaiting && minWaiting < reduced) {
            reduced = minWaiting;
        }
        if (next < reduced) {
            next = reduced;
        }
    }

    if (!PendingSiblingSteps.empty()) {
        auto it = PendingSiblingSteps.begin();
        if (*it < next) {
            next = *it;
        }
    }

    // Adjust to the closest step that snaps to the resolution grid
    if (next < current) {
        current = current / resolution * resolution;
        if (next < current) {
            next = current;
        }
    }

    // Avoid scheduling more events if another is already pending
    if (!PendingPlanTicks.empty() && PendingPlanTicks.front() <= next) {
        return;
    }

    // Calculate a delay until we can plan the desired next step
    TDuration delay = Min(TInstant::MilliSeconds(next) - now, MaxPlanTickDelay);

    // Schedule using an absolute deadline so we don't wake up early due to stale timer
    YDB_LOG_TRACE("Scheduling step",
        {"coordinator", TabletID()},
        {"nextStep", next},
        {"delay", delay},
        {"atMonotonic", (monotonic + delay)});
    if (delay > TDuration::Zero()) {
        Schedule(monotonic + delay, NActors::NewEvent<TEvPrivate::TEvPlanTick>(next));
    } else {
        Send(SelfId(), NActors::NewEvent<TEvPrivate::TEvPlanTick>(next));
    }
    PendingPlanTicks.push_front(next);
}

void TTxCoordinator::SchedulePlanTickExact(ui64 next) {
    if (next <= VolatileState.LastPlanned) {
        return;
    }

    if (!PendingPlanTicks.empty() && PendingPlanTicks.front() <= next) {
        return;
    }

    const ui64 timeShiftMs = PlanAheadTimeShiftMs;
    const TInstant now = TAppData::TimeProvider->Now() + TDuration::MilliSeconds(timeShiftMs);
    const TMonotonic monotonic = AppData()->MonotonicTimeProvider->Now();

    TDuration delay = Min(TInstant::MilliSeconds(next) - now, MaxPlanTickDelay);

    YDB_LOG_TRACE("Scheduling step",
        {"coordinator", TabletID()},
        {"nextStep", next},
        {"delay", delay},
        {"atMonotonic", (monotonic + delay)});
    if (delay > TDuration::Zero()) {
        Schedule(monotonic + delay, NActors::NewEvent<TEvPrivate::TEvPlanTick>(next));
    } else {
        Send(SelfId(), NActors::NewEvent<TEvPrivate::TEvPlanTick>(next));
    }
    PendingPlanTicks.push_front(next);
}

void TTxCoordinator::SchedulePlanTickAligned(ui64 next) {
    if (next <= VolatileState.LastPlanned) {
        return;
    }

    if (!PendingPlanTicks.empty() && PendingPlanTicks.front() <= next) {
        return;
    }

    SchedulePlanTickExact(AlignPlanStep(next));
}

ui64 TTxCoordinator::AlignPlanStep(ui64 step, bool volatilePlan) {
    const ui64 minResolution = MinPlanResolutionMs;
    const ui64 resolution = Max(minResolution, volatilePlan ? ui64(1) : Config.Resolution);
    return ((step + resolution - 1) / resolution * resolution);
}

void TTxCoordinator::Handle(TEvPrivate::TEvPlanTick::TPtr &ev, const TActorContext &ctx) {
    //LOG_DEBUG_S(ctx, NKikimrServices::TX_COORDINATOR, "tablet# " << TabletID() << " HANDLE EvPlanTick LastPlanned " << VolatileState.LastPlanned);

    if (VolatileState.Preserved) {
        // Avoid planning any new transactions, wait until we are stopped
        return;
    }

    ui64 next = ev->Get()->Step;
    while (!PendingPlanTicks.empty() && PendingPlanTicks.front() <= next) {
        PendingPlanTicks.pop_front();
    }

    if (VolatileState.Queue.Unsorted) {
        while (!VolatileState.Queue.Unsorted->empty()) {
            auto& proposal = VolatileState.Queue.Unsorted->front();
            PlanTx(std::move(proposal), ctx);
            VolatileState.Queue.Unsorted->pop_front();
        }
        VolatileState.Queue.Unsorted.reset();
    }

    const ui64 minResolution = MinPlanResolutionMs;
    const ui64 resolution = Max(minResolution, Config.Resolution);
    const ui64 timeShiftMs = PlanAheadTimeShiftMs;
    const TInstant now = TAppData::TimeProvider->Now() + TDuration::MilliSeconds(timeShiftMs);

    // Check the step corresponding to current time
    ui64 current = now.MilliSeconds();
    if (current < next) {
        // We cannot plan this yet, schedule some other step
        return SchedulePlanTick();
    }

    // Snap to grid and prefer planning current time instead of some past
    current = current / resolution * resolution;
    if (next < current) {
        next = current;
    }

    if (next <= VolatileState.LastPlanned) {
        // This step has already been planned, schedule the next time
        return SchedulePlanTick();
    }

    std::deque<TQueueType::TSlot> slots;

    if (!VolatileState.Queue.RapidSlot.empty()) {
        slots.push_back(std::move(VolatileState.Queue.RapidSlot));
        VolatileState.Queue.RapidSlot.clear();
    }

    while (!VolatileState.Queue.Low.empty()) {
        auto frontIt = VolatileState.Queue.Low.begin();
        if (frontIt->first > next)
            break;

        if (!frontIt->second.empty()) {
            slots.push_back(std::move(frontIt->second));
        }

        VolatileState.Queue.Low.erase(frontIt);
    }

    if (slots.empty()) {
        VolatileState.LastEmptyStep = next;
    }
    VolatileState.LastPlanned = next;

    NotifyUpdatedLastStep();
    Execute(CreateTxPlanStep(next, std::move(slots)), ctx);
    SchedulePlanTick();
}

void TTxCoordinator::Handle(TEvMediatorQueueConfirmations::TPtr &ev, const TActorContext &ctx) {
    TEvMediatorQueueConfirmations *msg = ev->Get();
    YDB_LOG_DEBUG_CTX(ctx, "HANDLE EvMediatorQueueConfirmations",
        {"tablet", TabletID()},
        {"mediatorId", msg->Confirmations->MediatorId});
    Execute(CreateTxMediatorConfirmations(std::move(msg->Confirmations)), ctx);
}

void TTxCoordinator::Handle(TEvMediatorQueueStop::TPtr &ev, const TActorContext &ctx) {
    const TEvMediatorQueueStop *msg = ev->Get();
    YDB_LOG_DEBUG_CTX(ctx, "HANDLE EvMediatorQueueStop",
        {"tablet", TabletID()},
        {"mediatorId", msg->MediatorId});
    TMediator &mediator = Mediator(msg->MediatorId, ctx);
    mediator.Active = false;
}

void TTxCoordinator::Handle(TEvMediatorQueueRestart::TPtr &ev, const TActorContext &ctx) {
    const TEvMediatorQueueRestart *msg = ev->Get();
    YDB_LOG_NOTICE_CTX(ctx, "HANDLE EvMediatorQueueRestart",
        {"tablet", TabletID()},
        {"mediatorId", msg->MediatorId});

    TMediator &mediator = Mediator(msg->MediatorId, ctx);
    mediator.Active = true;
    SendMediatorStep(mediator, ctx);
}

void TTxCoordinator::SendStepConfirmations(TCoordinatorStepConfirmations &confirmations, const TActorContext &ctx) {
    while (!confirmations.Queue.empty()) {
        auto &x = confirmations.Queue.front();
        YDB_LOG_DEBUG_CTX(ctx, "SEND EvProposeTransactionStatus to proxy",
            {"tablet", TabletID()},
            {"txid", x.TxId},
            {"step", x.Step},
            {"status", x.Status},
            {"proxy", x.ProxyId});
        ctx.Send(x.ProxyId, new TEvTxProxy::TEvProposeTransactionStatus(x.Status, x.TxId, x.Step));
        if (VolatileState.LastConfirmedStep < x.Step) {
            VolatileState.LastConfirmedStep = x.Step;
        }
        confirmations.Queue.pop_front();
    }
}

void TTxCoordinator::DoConfiguration(const TEvSubDomain::TEvConfigure &ev, const TActorContext &ctx, const TActorId &ackTo) {
    const TEvSubDomain::TEvConfigure::ProtoRecordType &record = ev.Record;

    if(0 == record.MediatorsSize()) {
        YDB_LOG_ERROR_CTX(ctx, "HANDLE EvCoordinatorConfiguration received empty mediators set",
            {"tablet", TabletID()},
            {"version", record.GetVersion()});
        Y_ABORT("empty mediators set");
        return;
    }

    TVector<TTabletId> mediators;
    mediators.reserve(record.MediatorsSize());

    for (auto id: record.GetMediators()) {
        Y_ABORT_UNLESS(TabletID() != id, "found self id in mediators list");
        mediators.push_back(id);
    }

    Execute(CreateTxConfigure(ackTo, record.GetVersion(), record.GetPlanResolution(), mediators, record), ctx);
}

void TTxCoordinator::Handle(TEvSubDomain::TEvConfigure::TPtr &ev, const TActorContext &ctx) {
    const TEvSubDomain::TEvConfigure::ProtoRecordType &record = ev->Get()->Record;
    YDB_LOG_NOTICE_CTX(ctx, "HANDLE TEvConfigure",
        {"tablet", TabletID()},
        {"version", record.GetVersion()});

    DoConfiguration(*ev->Get(), ctx, ev->Sender);
}

void TTxCoordinator::Handle(TEvTabletPipe::TEvServerConnected::TPtr& ev, const TActorContext&) {
    auto res = PipeServers.emplace(
        std::piecewise_construct,
        std::forward_as_tuple(ev->Get()->ServerId),
        std::forward_as_tuple());
    Y_VERIFY_S(res.second, "Unexpected TEvServerConnected for " << ev->Get()->ServerId);
}

void TTxCoordinator::Handle(TEvTabletPipe::TEvServerDisconnected::TPtr& ev, const TActorContext& ctx) {
    auto it = PipeServers.find(ev->Get()->ServerId);
    Y_VERIFY_S(it != PipeServers.end(), "Unexpected TEvServerDisconnected for " << ev->Get()->ServerId);

    for (auto& pr : it->second.LastStepSubscribers) {
        LastStepSubscribers.erase(pr.first);
    }

    PipeServers.erase(it);

    if (ReadStepSubscriptionManager) {
        ctx.Send(ReadStepSubscriptionManager, NActors::NewEvent<TEvPrivate::TEvPipeServerDisconnected>(ev->Get()->ServerId));
    }
}

void TTxCoordinator::SendViaSession(const TActorId& sessionId, const TActorId& target, IEventBase* event, ui32 flags, ui64 cookie) {
    THolder<IEventHandle> ev = MakeHolder<IEventHandle>(target, SelfId(), event, flags, cookie);

    if (sessionId) {
        ev->Rewrite(TEvInterconnect::EvForward, sessionId);
    }

    TActivationContext::Send(ev.Release());
}

void TTxCoordinator::IcbRegister() {
    if (!IcbRegistered) {
        auto& icb = *AppData()->Icb;
        TControlBoard::RegisterSharedControl(EnableLeaderLeases, icb.CoordinatorControls.EnableLeaderLeases);
        TControlBoard::RegisterSharedControl(MinLeaderLeaseDurationUs, icb.CoordinatorControls.MinLeaderLeaseDurationUs);
        TControlBoard::RegisterSharedControl(VolatilePlanLeaseMs, icb.CoordinatorControls.VolatilePlanLeaseMs);
        TControlBoard::RegisterSharedControl(PlanAheadTimeShiftMs, icb.CoordinatorControls.PlanAheadTimeShiftMs);
        TControlBoard::RegisterSharedControl(MinPlanResolutionMs, icb.CoordinatorControls.MinPlanResolutionMs);
        IcbRegistered = true;
    }
}

bool TTxCoordinator::ReadOnlyLeaseEnabled() {
    IcbRegister();
    ui64 value = EnableLeaderLeases;
    return value != 0;
}

TDuration TTxCoordinator::ReadOnlyLeaseDuration() {
    IcbRegister();
    ui64 value = MinLeaderLeaseDurationUs;
    return TDuration::MicroSeconds(value);
}

void TTxCoordinator::OnActivateExecutor(const TActorContext &ctx) {
    IcbRegister();
    TryInitMonCounters(ctx);
    Executor()->RegisterExternalTabletCounters(TabletCountersPtr);
    Execute(CreateTxSchema(), ctx);
}

void TTxCoordinator::TryInitMonCounters(const TActorContext &ctx) {
    if (MonCounters.Coordinator)
        return;

    auto &counters = AppData(ctx)->Counters;
    MonCounters.Coordinator = GetServiceCounters(counters, "coordinator");
    MonCounters.TxIn = MonCounters.Coordinator->GetCounter("TxIn", true);
    MonCounters.TxPlanned = MonCounters.Coordinator->GetCounter("TxPlanned", true);
    MonCounters.TxDeclined = MonCounters.Coordinator->GetCounter("TxDeclined", true);
    MonCounters.TxInFly = MonCounters.Coordinator->GetCounter("TxInFly", false);
    MonCounters.StepsUncommited = MonCounters.Coordinator->GetCounter("StepsUncommited", false);
    MonCounters.StepsInFly = MonCounters.Coordinator->GetCounter("StepsInFly", false);

    MonCounters.PlanTxCalls = MonCounters.Coordinator->GetCounter("PlanTx/Calls", true);
    MonCounters.PlanTxOutdated = MonCounters.Coordinator->GetCounter("PlanTx/Outdated", true);
    MonCounters.PlanTxAccepted = MonCounters.Coordinator->GetCounter("PlanTx/Accepted", true);

    MonCounters.StepConsideredTx = MonCounters.Coordinator->GetCounter("Step/ConsideredTx", true);
    MonCounters.StepOutdatedTx = MonCounters.Coordinator->GetCounter("Step/OutdatedTx", true);
    MonCounters.StepPlannedDeclinedTx = MonCounters.Coordinator->GetCounter("Step/PlannedDeclinedTx", true);
    MonCounters.StepPlannedTx = MonCounters.Coordinator->GetCounter("Step/PlannedTx", true);
    MonCounters.StepDeclinedNoSpaceTx = MonCounters.Coordinator->GetCounter("Step/DeclinedNoSpaceTx", true);

    MonCounters.TxFromReceiveToPlan = MonCounters.Coordinator->GetHistogram(
        "TxFromReceiveToPlanMs", NMonitoring::ExponentialHistogram(20, 2, 1));
    MonCounters.TxPlanLatency = MonCounters.Coordinator->GetHistogram(
        "TxPlanLatencyMs", NMonitoring::ExponentialHistogram(20, 2, 1));
}

void TTxCoordinator::SendMediatorStep(TMediator &mediator, const TActorContext &ctx) {
    if (VolatileState.Preserved) {
        // We don't want to send new steps when state has been preserved and
        // potentially sent to newer generations.
        return;
    }

    if (!mediator.Active) {
        // We don't want to update LastSentStep when mediators are not connected
        return;
    }

    std::unique_ptr<TEvMediatorQueueStep> msg;
    while (!mediator.Queue.empty()) {
        auto it = mediator.Queue.begin();
        if (!it->Confirmed) {
            break;
        }

        for (const auto& tx: it->Transactions) {
            YDB_LOG_DEBUG_CTX(ctx, "Send to mediator",
                {"tablet", TabletID()},
                {"mediator", it->MediatorId},
                {"step", it->Step},
                {"txid", tx.TxId},
                {"marker", "C2"});
        }

        if (VolatileState.LastSentStep < it->Step) {
            VolatileState.LastSentStep = it->Step;
            if (ReadStepSubscriptionManager) {
                ctx.Send(ReadStepSubscriptionManager, NActors::NewEvent<TEvPrivate::TEvReadStepUpdated>(VolatileState.LastSentStep));
            }
        }

        if (!msg) {
            msg.reset(NActors::NewEvent<TEvMediatorQueueStep>());
        }
        msg->SpliceStep(mediator.Queue, it);
    }

    if (msg) {
        ctx.Send(mediator.QueueActor, msg.release());
    }
}

bool TTxCoordinator::OnRenderAppHtmlPage(NMon::TEvRemoteHttpInfo::TPtr ev, const TActorContext &ctx) {
    if (!Executor() || !Executor()->GetStats().IsActive)
        return false;

    if (!ev)
        return true;

    Execute(CreateTxMonitoring(ev), ctx);
    return true;
}

void TTxCoordinator::OnTabletStop(TEvTablet::TEvTabletStop::TPtr &ev, const TActorContext &ctx) {
    const auto* msg = ev->Get();

    YDB_LOG_INFO_CTX(ctx, "OnTabletStop",
        {"tablet", TabletID()},
        {"reason", msg->GetReason()});

    switch (msg->GetReason()) {
        case TEvTablet::TEvTabletStop::ReasonStop:
        case TEvTablet::TEvTabletStop::ReasonDemoted:
        case TEvTablet::TEvTabletStop::ReasonIsolated:
            // Keep trying to stop gracefully
            if (!Stopping) {
                Stopping = true;
                OnStopGuardStarting(ctx);
                Execute(CreateTxStopGuard(), ctx);
            }
            return;

        case TEvTablet::TEvTabletStop::ReasonUnknown:
        case TEvTablet::TEvTabletStop::ReasonStorageBlocked:
        case TEvTablet::TEvTabletStop::ReasonStorageFailure:
            // New commits are impossible, stop immediately
            break;
    }

    Stopping = true;
    return TTabletExecutedFlat::OnTabletStop(ev, ctx);
}

void TTxCoordinator::OnStopGuardStarting(const TActorContext &ctx) {
    auto processQueue = [&](auto &queue) {
        while (!queue.empty()) {
            auto& proposal = queue.front();
            SendTransactionStatus(proposal.Proxy,
                    TEvTxProxy::TEvProposeTransactionStatus::EStatus::StatusRestarting,
                    proposal.TxId, 0, ctx, TabletID());
            queue.pop_front();
        }
    };

    if (VolatileState.Queue.Unsorted) {
        processQueue(*VolatileState.Queue.Unsorted);
        VolatileState.Queue.Unsorted.reset();
    }

    processQueue(VolatileState.Queue.RapidSlot);

    for (auto &kv : VolatileState.Queue.Low) {
        processQueue(kv.second);
    }
    VolatileState.Queue.Low.clear();
}

void TTxCoordinator::OnStopGuardComplete(const TActorContext &ctx) {
    // We have cleanly completed the last commit
    ctx.Send(Tablet(), NActors::NewEvent<TEvTablet::TEvTabletStopped>());
}

} // namespace NFlatTxCoordinator
} // namespace NKikimr
