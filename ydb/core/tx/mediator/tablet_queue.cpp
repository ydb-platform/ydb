#include "mediator_impl.h"

#include <ydb/library/actors/core/log.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/hfunc.h>
#include <ydb/library/actors/core/interconnect.h>
#include <ydb/core/base/counters.h>
#include <ydb/core/base/statestorage.h>
#include <ydb/core/base/appdata.h>
#include <ydb/library/services/services.pb.h>
#include <ydb/core/tx/coordinator/coordinator.h>
#include <ydb/core/tx/tx_processing.h>
#include <ydb/core/tx/time_cast/time_cast.h>
#include <ydb/core/tablet/tablet_pipe_client_cache.h>

#include <util/string/builder.h>
#include <util/generic/hash_set.h>
#include <util/generic/set.h>

#include <deque>

namespace NKikimr {
namespace NTxMediator {

class TTxMediatorTabletQueue : public TActor<TTxMediatorTabletQueue> {
    struct TEvFlushUnfreezes final
        : TEventLocal<TEvFlushUnfreezes, EventSpaceBegin(TEvents::ES_PRIVATE) + 12> {};
    struct TEvRunPrewarm : TEventLocal<TEvRunPrewarm, EventSpaceBegin(TEvents::ES_PRIVATE) + 10> {};
    struct TEvExpirePrewarm : TEventLocal<TEvExpirePrewarm, EventSpaceBegin(TEvents::ES_PRIVATE) + 11> {};

    struct TPrewarmPipe {
        TActorId Client;
        TMonotonic Expires;
    };

    // Use the ordinary cache so a successful connection can be reused by
    // SendToTablet. A hint alone must never start retries or a Hive dead check.
    struct TPipeFactory final : NTabletPipe::IClientFactory {
        THashMap<TTabletId, TPrewarmPipe> Prewarming;

        TActorId CreateClient(const TActorContext& ctx, ui64 tablet, const NTabletPipe::TClientConfig& config) override {
            if (Prewarming.contains(tablet)) {
                return ctx.Register(NTabletPipe::CreateClient(ctx.SelfID, tablet));
            }
            return ctx.Register(NTabletPipe::CreateClient(ctx.SelfID, tablet, config));
        }
    };

    struct TStepEntry;
    struct TGranularWatcher;
    struct TGranularServer;

    struct TTabletEntry : TIntrusiveListItem<TTabletEntry> {
        enum class EState {
            Init,
            Connecting,
            Connected,
        };

        struct TStep : TIntrusiveListItem<TStep> {
            TStepEntry* const StepRef;
            // The current list of transactions
            TVector<TTx> Transactions;

            TStep(TStepEntry* stepRef)
                : StepRef(stepRef)
            {}
        };

        const ui64 TabletId;
        EState State = EState::Init;
        bool DispatchDeferred = false;
        // We usually have at most a couple of steps inflight
        // Making it a list complicates things and not worth it
        TMap<TStepId, TStep> Queue;
        // A set of watchers that are watching this tablet
        THashSet<TGranularWatcher*> Watchers;

        explicit TTabletEntry(ui64 tabletId)
            : TabletId(tabletId)
        {}

        bool Redundant() const {
            return State == EState::Init && Queue.empty() && Watchers.empty();
        }

        void MergeOutOfOrder(TStep* sx, TVector<TTx>&& update);
    };

    struct TStepEntry {
        const TStepId Step;
        TIntrusiveList<TTabletEntry::TStep> TabletSteps;
        bool Batched = false;

        explicit TStepEntry(TStepId step)
            : Step(step)
        {}
    };

    struct TGranularWatcher : public TIntrusiveListItem<TGranularWatcher> {
        const TActorId ActorId;
        ui64 SubscriptionId = 0;
        ui64 Cookie = 0;
        TGranularServer* Server = nullptr;
        TActorId SessionId;
        THashMap<TTabletEntry*, ui64> Tablets; // tablet -> frozen step (max when not frozen)
        std::unique_ptr<TEvMediatorTimecast::TEvGranularUpdate> NextUpdate;

        explicit TGranularWatcher(const TActorId& actorId)
            : ActorId(actorId)
        {}
    };

    struct TGranularServer {
        TActorId ServerId;
        TIntrusiveList<TGranularWatcher> Watchers;

        explicit TGranularServer(const TActorId& serverId)
            : ServerId(serverId)
        {}
    };

    TTabletEntry* EnsureTablet(ui64 tabletId) {
        TTabletEntry* tabletEntry = Tablets.FindPtr(tabletId);
        if (tabletEntry == nullptr) {
            auto res = Tablets.emplace(
                std::piecewise_construct,
                std::forward_as_tuple(tabletId),
                std::forward_as_tuple(tabletId));
            tabletEntry = &res.first->second;
        }
        return tabletEntry;
    }

    void SendToTablet(TTabletEntry::TStep* tabletStep, ui64 tabletId, const TActorContext& ctx) {
        auto evx = std::make_unique<TEvTxProcessing::TEvPlanStep>(tabletStep->StepRef->Step, Mediator, tabletId);
        evx->Record.MutableTransactions()->Reserve(tabletStep->Transactions.size());
        for (const TTx& tx : tabletStep->Transactions) {
            NKikimrTx::TMediatorTransaction* x = evx->Record.AddTransactions();
            x->SetTxId(tx.TxId);
            if (tx.Moderator)
                x->SetModerator(tx.Moderator);
            ActorIdToProto(TActorId(), x->MutableAckTo());
            YDB_LOG_DEBUG_CTX_COMP(ctx, NKikimrServices::TX_MEDIATOR_PRIVATE, "Send from to tablet marker M5lu",
                {"mediator", Mediator},
                {"tabletId", tabletId},
                {"step", tabletStep->StepRef->Step},
                {"txid", tx.TxId});
        }
        YDB_LOG_DEBUG_CTX_COMP(ctx, NKikimrServices::TX_MEDIATOR_TABLETQUEUE, "SEND",
            {"actor", ctx.SelfID},
            {"mediator", Mediator},
            {"to", tabletId},
            {"evx", evx->ToString()});
        Pipes->Send(ctx, tabletId, evx.release());
    }

    void UpdateTimecastLag(const TActorContext& ctx) {
        if (!TimecastLagCounter) {
            TimecastLagCounter = GetServiceCounters(AppData(ctx)->Counters, "processing")
                ->GetSubgroup("mediator", ToString(Mediator))
                ->GetSubgroup("sensor", "TimecastLag")
                ->GetNamedCounter("Bucket", ToString(HashBucket));
        }

        *TimecastLagCounter = (AcceptedStep - CommitedStep);
    }

    void CheckStepHead(const TActorContext& ctx, bool newAcceptedStep = false) {
        Y_UNUSED(ctx);

        bool updateTimecast = false;
        while (!Steps.empty()) {
            auto& step = Steps.front();
            if (step.Step > AcceptedStep) {
                break; // step not yet complete
            }
            if (!step.TabletSteps.Empty()) {
                break; // step has unacknowledged transactions
            }

            CommitedStep = step.Step;
            updateTimecast = true;
            Steps.pop_front();
        }

        if (updateTimecast || (newAcceptedStep && CommitedStep > 0)) {
            UpdateTimecastLag(ctx);
        }

        if (updateTimecast) {
            FlushUnfreezes(ctx);
            TEvMediatorTimecast::TEvUpdate evx;
            evx.Record.SetMediator(Mediator);
            evx.Record.SetBucket(HashBucket);
            evx.Record.SetTimeBarrier(CommitedStep);
            TAllocChunkSerializer serializer;
            const bool success = evx.SerializeToArcadiaStream(&serializer);
            Y_ABORT_UNLESS(success);
            TIntrusivePtr<TEventSerializedData> data = serializer.Release(evx.CreateSerializationInfo(false));

            // todo: we must throttle delivery
            const ui32 sendFlags = IEventHandle::FlagTrackDelivery;
            for (const TActorId& x : TimecastWatches) {
                YDB_LOG_DEBUG_CTX_COMP(ctx, NKikimrServices::TX_MEDIATOR_TABLETQUEUE, "SEND",
                    {"actor", ctx.SelfID},
                    {"mediator", Mediator},
                    {"to", x},
                    {"evx", evx});
                ctx.Send(new IEventHandle(TEvMediatorTimecast::TEvUpdate::EventType, sendFlags, x, ctx.SelfID, data, 0));
            }
        }
    }

    void Handle(TEvMediatorTimecast::TEvWatch::TPtr& ev, const TActorContext& ctx) {
        if (ev->Sender != Owner) {
            return;
        }

        // Bound memory even when copies are cancelled or hints arrive faster
        // than a bucket can open connections.
        constexpr size_t MaxSpeculative = 8192;
        for (ui64 id : ev->Get()->Record.GetPrewarmTabletIds()) {
            if (PendingPrewarm.size() + PipeFactory->Prewarming.size() + IdlePipes.size() >= MaxSpeculative) {
                break;
            }
            const auto* entry = Tablets.FindPtr(id);
            if (!entry || (entry->State == TTabletEntry::EState::Init && entry->Queue.empty())) {
                PendingPrewarm.insert(id);
            }
        }
        SchedulePrewarm(ctx);
    }

    void SchedulePrewarm(const TActorContext& ctx) {
        if (!PendingPrewarm.empty() && !PrewarmScheduled && PipeFactory->Prewarming.size() < MaxPrewarmInFlight) {
            ctx.Schedule(TDuration::MilliSeconds(2), NActors::NewEvent<TEvRunPrewarm>());
            PrewarmScheduled = true;
        }
    }

    void RunPrewarm(const TActorContext& ctx) {
        PrewarmScheduled = false;
        constexpr size_t AttemptsPerTick = 32;
        for (size_t i = 0; i < AttemptsPerTick && !PendingPrewarm.empty()
                && PipeFactory->Prewarming.size() < MaxPrewarmInFlight; ++i) {
            const auto id = *PendingPrewarm.begin();
            PendingPrewarm.erase(PendingPrewarm.begin());
            auto* entry = EnsureTablet(id);
            if (entry->State != TTabletEntry::EState::Init || !entry->Queue.empty()) {
                continue;
            }

            auto& attempt = PipeFactory->Prewarming[id];
            attempt.Expires = ctx.Monotonic() + PrewarmConnectTimeout;
            entry->State = TTabletEntry::EState::Connecting;
            attempt.Client = Pipes->Prepare(ctx, id);
        }
        ScheduleExpiry(ctx);
        SchedulePrewarm(ctx);
    }

    void ScheduleExpiry(const TActorContext& ctx) {
        if (ExpiryScheduled) {
            return;
        }

        // A plan may be waiting for a stalled connection. Wake up at the
        // earliest outstanding deadline, even when the previous tick was
        // just before it. A new attempt cannot expire before this timer.
        auto next = IdlePipes.empty() ? TMonotonic::Max() : ctx.Monotonic() + PrewarmConnectTimeout;
        for (const auto& [_, attempt] : PipeFactory->Prewarming) {
            if (attempt.Client && attempt.Expires < next) {
                next = attempt.Expires;
            }
        }
        if (next != TMonotonic::Max()) {
            ctx.Schedule(next, NActors::NewEvent<TEvExpirePrewarm>());
            ExpiryScheduled = true;
        }
    }

    void ExpirePrewarm(const TActorContext& ctx) {
        ExpiryScheduled = false;
        const auto now = ctx.Monotonic();
        for (auto& [_, attempt] : PipeFactory->Prewarming) {
            if (attempt.Expires <= now) {
                // Keep the marker until ClientConnected releases the slot.
                // If a plan arrived, a failed attempt will reopen a normal pipe.
                NTabletPipe::CloseAndForgetClient(SelfId(), attempt.Client);
            }
        }
        for (auto it = IdlePipes.begin(); it != IdlePipes.end();) {
            if (it->second.Expires <= now) {
                // Keep the connection in the cache until ClientDestroyed.
                // A concurrent plan is then replayed by the usual reconnect path.
                NTabletPipe::CloseClient(ctx, it->second.Client);
                IdlePipes.erase(it++);
            } else {
                ++it;
            }
        }
        ScheduleExpiry(ctx);
    }

    void Handle(TEvTxMediator::TEvCommitTabletStep::TPtr& ev, const TActorContext& ctx) {
        TEvTxMediator::TEvCommitTabletStep* msg = ev->Get();
        const TStepId step = msg->Step;
        const TTabletId tabletId = msg->TabletId;

        YDB_LOG_DEBUG_CTX_COMP(ctx, NKikimrServices::TX_MEDIATOR_TABLETQUEUE, "HANDLE",
            {"actor", ctx.SelfID},
            {"mediator", Mediator},
            {"msg", msg->ToString()},
            {"marker", "M4"});

        EnqueueTabletStep(step, tabletId, msg->Transactions, ctx);
    }

    void Handle(TEvTxMediator::TEvCommitTabletStepBatch::TPtr& ev, const TActorContext& ctx) {
        auto* msg = ev->Get();
        for (auto& entry : msg->Tablets) {
            EnqueueTabletStep(msg->Step, entry.TabletId, entry.Transactions, ctx);
            ActiveStep->Batched = true;
        }
    }

    void EnqueueTabletStep(TStepId step, TTabletId tabletId, TVector<TTx>& transactions, const TActorContext& ctx) {
        PendingPrewarm.erase(tabletId);
        IdlePipes.erase(tabletId);
        TTabletEntry* tabletEntry = EnsureTablet(tabletId);
        if (!ActiveStep) {
            Y_ABORT_UNLESS(AcceptedStep < step);
            ActiveStep = &Steps.emplace_back(step);
        }

        Y_ABORT_UNLESS(ActiveStep->Step == step);

        auto res = tabletEntry->Queue.emplace(
            std::piecewise_construct,
            std::forward_as_tuple(step),
            std::forward_as_tuple(ActiveStep));
        Y_ABORT_UNLESS(res.second);

        TTabletEntry::TStep* tabletStep = &res.first->second;
        tabletStep->Transactions.swap(transactions);
        ActiveStep->TabletSteps.PushBack(tabletStep);
        ActiveTablets.PushBack(tabletEntry);

        // Always register the complete step before deferring delivery. Granular
        // timecast freezes queued recipients, while other tablets can advance.
        if (tabletEntry->DispatchDeferred) {
            return; // A later step must not pass the deferred head.
        }
        if (tabletStep->Transactions.size() == 1 && tabletStep->Transactions.front().PacedCopy
                && tabletEntry->Queue.size() == 1) {
            tabletEntry->DispatchDeferred = true;
            DeferredCopies.emplace_back(tabletId, step);
            if (DeferredCopies.size() == 1) {
                ScheduleCopyBatch(ctx);
            }
            return;
        }

        switch (tabletEntry->State) {
        case TTabletEntry::EState::Init:
            Pipes->Prepare(ctx, tabletId);
            tabletEntry->State = TTabletEntry::EState::Connecting;
            break;
        case TTabletEntry::EState::Connecting:
            break;
        case TTabletEntry::EState::Connected:
            SendToTablet(tabletStep, tabletId, ctx);
            break;
        }
    }

    void ScheduleCopyBatch(const TActorContext& ctx) {
        // Never gate the next batch on acknowledgements. Source and
        // destination tablets may depend on one another.
        ctx.Schedule(TDuration::MilliSeconds(5), NActors::NewEvent<TEvents::TEvWakeup>());
    }

    void DispatchCopyBatch(const TActorContext& ctx) {
        constexpr size_t TabletsPerBatch = 64;
        for (size_t i = 0; i < TabletsPerBatch && !DeferredCopies.empty(); ++i) {
            auto [tabletId, step] = DeferredCopies.front();
            DeferredCopies.pop_front();
            auto* entry = Tablets.FindPtr(tabletId);
            if (!entry || !entry->DispatchDeferred || entry->Queue.begin()->first != step) {
                continue; // Pipe reported a dead tablet before this turn.
            }

            entry->DispatchDeferred = false;
            if (entry->State == TTabletEntry::EState::Init) {
                Pipes->Prepare(ctx, tabletId);
                entry->State = TTabletEntry::EState::Connecting;
            } else if (entry->State == TTabletEntry::EState::Connected) {
                SendQueuedSteps(entry, ctx);
            }
            // For a connecting pipe, TEvClientConnected flushes the queue.
        }
        if (!DeferredCopies.empty()) {
            ScheduleCopyBatch(ctx);
        }
    }

    void SendQueuedSteps(TTabletEntry* entry, const TActorContext& ctx) {
        for (auto& pr : entry->Queue) {
            SendToTablet(&pr.second, entry->TabletId, ctx);
        }
    }

    void Handle(TEvTxMediator::TEvOoOTabletStep::TPtr &ev, const TActorContext &ctx) {
        TEvTxMediator::TEvOoOTabletStep* msg = ev->Get();
        const TStepId step = msg->Step;
        const TTabletId tabletId = msg->TabletId;
        YDB_LOG_DEBUG_CTX_COMP(ctx, NKikimrServices::TX_MEDIATOR_TABLETQUEUE, "HANDLE",
            {"actor", ctx.SelfID},
            {"mediator", Mediator},
            {"msg", msg->ToString()});

        Y_ABORT_UNLESS(step <= AcceptedStep);

        TTabletEntry* tabletEntry = Tablets.FindPtr(tabletId);
        if (tabletEntry == nullptr) {
            // We don't have a tablet entry, which means no steps inflight
            AckTransactions(tabletId, step, msg->Transactions, ctx);
            return;
        }

        auto it = tabletEntry->Queue.find(step);
        if (it == tabletEntry->Queue.end()) {
            // This step is already confirmed, reply immediately
            AckTransactions(tabletId, step, msg->Transactions, ctx);
            return;
        }

        // Save possibly updated AckTo for later
        tabletEntry->MergeOutOfOrder(&it->second, std::move(msg->Transactions));
    }

    void Handle(TEvTabletPipe::TEvClientConnected::TPtr &ev, const TActorContext &ctx) {
        const TEvTabletPipe::TEvClientConnected* msg = ev->Get();
        const TTabletId tabletId = msg->TabletId;
        YDB_LOG_DEBUG_CTX_COMP(ctx, NKikimrServices::TX_MEDIATOR_TABLETQUEUE, "HANDLE",
            {"actor", ctx.SelfID},
            {"mediator", Mediator},
            {"msg", msg->ToString()});

        TTabletEntry* tabletEntry = Tablets.FindPtr(tabletId);
        Y_ABORT_UNLESS(tabletEntry && tabletEntry->State == TTabletEntry::EState::Connecting);

        const bool prewarm = PipeFactory->Prewarming.erase(tabletId);
        if (prewarm) {
            SchedulePrewarm(ctx);
        }
        if (!Pipes->OnConnect(ev)) {
            if (prewarm) {
                // A speculative failure says nothing about a transaction that
                // arrived during the attempt. Retry with the normal policy.
                if (!tabletEntry->DispatchDeferred && !tabletEntry->Queue.empty()) {
                    Pipes->Prepare(ctx, tabletId);
                } else {
                    tabletEntry->State = TTabletEntry::EState::Init;
                    if (tabletEntry->Redundant()) {
                        Tablets.erase(tabletId);
                    }
                }
                return;
            }
            if (msg->Dead) {
                YDB_LOG_WARN_CTX_COMP(ctx, NKikimrServices::TX_MEDIATOR_TABLETQUEUE, "HANDLE TEvClientConnected(Dead=true)",
                    {"actor", ctx.SelfID},
                    {"mediator", Mediator});

                tabletEntry->State = TTabletEntry::EState::Init;
                tabletEntry->DispatchDeferred = false;
                if (!tabletEntry->Queue.empty()) {
                    auto it = tabletEntry->Queue.begin();
                    while (it != tabletEntry->Queue.end()) {
                        TTabletEntry::TStep* sx = &it->second;
                        AckTransactions(tabletId, sx->StepRef->Step, sx->Transactions, ctx);
                        // Note: will also auto-remove itself from sx->StepRef->TabletSteps
                        it = tabletEntry->Queue.erase(it);
                    }
                    // Unfreeze tablet watchers that have been previously frozen
                    SendGranularTabletUpdate(tabletEntry, ctx);
                    // Acked steps may have changed committed head
                    CheckStepHead(ctx);
                }
                if (tabletEntry->Redundant()) {
                    Tablets.erase(tabletId);
                }
                return;
            }

            // Keep trying to reconnect
            Pipes->Prepare(ctx, tabletId);
            return;
        }

        tabletEntry->State = TTabletEntry::EState::Connected;
        if (prewarm && tabletEntry->Queue.empty()) {
            IdlePipes.emplace(tabletId, TPrewarmPipe{msg->ClientId, ctx.Monotonic() + TDuration::Minutes(5)});
            ScheduleExpiry(ctx);
        }
        if (!tabletEntry->DispatchDeferred) {
            SendQueuedSteps(tabletEntry, ctx);
        }
    }

    void Handle(TEvTabletPipe::TEvClientDestroyed::TPtr &ev, const TActorContext &ctx) {
        const TEvTabletPipe::TEvClientDestroyed* msg = ev->Get();
        const TTabletId tabletId = msg->TabletId;
        YDB_LOG_DEBUG_CTX_COMP(ctx, NKikimrServices::TX_MEDIATOR_TABLETQUEUE, "HANDLE",
            {"actor", ctx.SelfID},
            {"mediator", Mediator},
            {"msg", msg->ToString()});

        IdlePipes.erase(tabletId);
        Pipes->OnDisconnect(ev);

        TTabletEntry* tabletEntry = Tablets.FindPtr(tabletId);
        Y_ABORT_UNLESS(tabletEntry && tabletEntry->State == TTabletEntry::EState::Connected);

        // Deferred tablets will reconnect when their batch is dispatched.
        if (!tabletEntry->DispatchDeferred && !tabletEntry->Queue.empty()) {
            Pipes->Prepare(ctx, tabletId);
            tabletEntry->State = TTabletEntry::EState::Connecting;
            return;
        }

        tabletEntry->State = TTabletEntry::EState::Init;
        // Remove redundant disconnected tablets
        if (tabletEntry->Redundant()) {
            Tablets.erase(tabletId);
        }
    }

    void Handle(TEvTxMediator::TEvStepPlanComplete::TPtr& ev, const TActorContext& ctx) {
        const TEvTxMediator::TEvStepPlanComplete* msg = ev->Get();
        const TStepId step = msg->Step;
        YDB_LOG_DEBUG_CTX_COMP(ctx, NKikimrServices::TX_MEDIATOR_TABLETQUEUE, "HANDLE",
            {"actor", ctx.SelfID},
            {"mediator", Mediator},
            {"msg", msg->ToString()});

        Y_ABORT_UNLESS(AcceptedStep < step);

        if (ActiveStep) {
            Y_ABORT_UNLESS(ActiveStep->Step == step);
            ActiveStep = nullptr;
        } else {
            // Create a new empty step
            Steps.emplace_back(step);
        }

        FlushUnfreezes(ctx);
        AcceptedStep = step;
        SendGranularLatestStepUpdate(ctx);
        Y_ABORT_UNLESS(ActiveTablets.Empty());
        CheckStepHead(ctx, /* newAcceptedStep */ true);
    }

    void Handle(TEvTxProcessing::TEvPlanStepAccepted::TPtr& ev, const TActorContext& ctx) {
        const NKikimrTx::TEvPlanStepAccepted& record = ev->Get()->Record;
        const TTabletId tabletId = record.GetTabletId();
        const TStepId step = record.GetStep();
        YDB_LOG_DEBUG_CTX_COMP(ctx, NKikimrServices::TX_MEDIATOR_TABLETQUEUE, "HANDLE",
            {"actor", ctx.SelfID},
            {"mediator", Mediator},
            {"ev", ev->Get()->ToString()});

        TTabletEntry* tabletEntry = Tablets.FindPtr(tabletId);
        if (!tabletEntry) {
            return;
        }

        auto it = tabletEntry->Queue.find(step);
        if (it == tabletEntry->Queue.end()) {
            return;
        }

        if (it != tabletEntry->Queue.begin() || tabletEntry->DispatchDeferred) {
            // Ignore confirmations for non-head or not yet dispatched steps
            // TODO: treat them as confirmation of all preceding steps?
            return;
        }

        TTabletEntry::TStep* sx = &it->second;
        // Note: in the past we didn't ack all transactions (except out-of-order
        // requests when coordinator reconnected), since they are acknowledged
        // by tablets. However, events from tablets to coordinator may be lost,
        // and those transactions will never be acknowledged until the network
        // between coordinator and mediator also flaps. In the future we might
        // want to avoid acking transactions by tablets directly, so it doesn't
        // introduce unnecessary interconnect chatter to single nodes.
        const bool batchUnfreeze = sx->StepRef->Batched;
        AckTransactions(tabletId, step, sx->Transactions, ctx);
        // Note: will also auto-remove itself from sx->StepRef->TabletSteps
        tabletEntry->Queue.erase(it);

        // Tablet's frozen step may have changed, update watchers
        SendGranularTabletUpdate(tabletEntry, ctx, batchUnfreeze);

        CheckStepHead(ctx);
    }

    void Handle(TEvTxMediator::TEvWatchBucket::TPtr& ev, const TActorContext &ctx) {
        YDB_LOG_DEBUG_CTX_COMP(ctx, NKikimrServices::TX_MEDIATOR_TABLETQUEUE, "HANDLE",
            {"actor", ctx.SelfID},
            {"mediator", Mediator},
            {"ev", ev->Get()->ToString()});
        const TActorId& source = ev->Get()->Source;
        TimecastWatches.insert(source);

        TEvMediatorTimecast::TEvUpdate evx(Mediator, HashBucket, CommitedStep);
        TAllocChunkSerializer serializer;
        const bool success = evx.SerializeToArcadiaStream(&serializer);
        Y_ABORT_UNLESS(success);
        TIntrusivePtr<TEventSerializedData> data = serializer.Release(evx.CreateSerializationInfo(false));

        YDB_LOG_DEBUG_CTX_COMP(ctx, NKikimrServices::TX_MEDIATOR_TABLETQUEUE, "SEND",
            {"actor", ctx.SelfID},
            {"mediator", Mediator},
            {"to", source},
            {"evx", evx});
        const ui32 sendFlags = IEventHandle::FlagTrackDelivery;
        ctx.Send(new IEventHandle(TEvMediatorTimecast::TEvUpdate::EventType, sendFlags, source, ctx.SelfID, data, 0));
    }

    void Handle(TEvents::TEvUndelivered::TPtr& ev, const TActorContext& ctx) {
        YDB_LOG_DEBUG_CTX_COMP(ctx, NKikimrServices::TX_MEDIATOR_TABLETQUEUE, "HANDLE TEvUndelivered",
            {"actor", ctx.SelfID},
            {"mediator", Mediator});
        // for now every non-delivery is reason to drop watch
        TimecastWatches.erase(ev->Sender);
    }

    void AckTransactions(TTabletId tablet, TStepId step, const TVector<TTx>& transactions, const TActorContext& ctx) {
        TMap<TActorId, std::unique_ptr<TEvTxProcessing::TEvPlanStepAck>> acks;
        for (const TTx &tx : transactions) {
            auto& ack = acks[tx.AckTo];
            if (!ack) {
                ack.reset(new TEvTxProcessing::TEvPlanStepAck(tablet, step, (const ui64 *)nullptr, (const ui64 *)nullptr));
            }
            ack->Record.AddTxId(tx.TxId);
        }

        for (auto& x : acks) {
            YDB_LOG_DEBUG_CTX_COMP(ctx, NKikimrServices::TX_MEDIATOR_TABLETQUEUE, "SEND",
                {"actor", ctx.SelfID},
                {"mediator", Mediator},
                {"toActorId", x.first},
                {"toAck", x.second->ToString()});
            ctx.Send(x.first, x.second.release());
        }
    }

    TGranularWatcher* EnsureGranularWatcher(const TActorId& actorId) {
        auto it = GranularWatchers.find(actorId);
        if (it == GranularWatchers.end()) {
            auto res = GranularWatchers.emplace(
                std::piecewise_construct,
                std::forward_as_tuple(actorId),
                std::forward_as_tuple(actorId));
            Y_ABORT_UNLESS(res.second);
            it = res.first;
        }
        return &it->second;
    }

    TGranularServer* EnsureGranularServer(const TActorId& serverId) {
        auto it = GranularServers.find(serverId);
        if (it == GranularServers.end()) {
            auto res = GranularServers.emplace(
                std::piecewise_construct,
                std::forward_as_tuple(serverId),
                std::forward_as_tuple(serverId));
            Y_ABORT_UNLESS(res.second);
            it = res.first;
        }
        return &it->second;
    }

    TStepId GetFrozenStep(TTabletEntry* tabletEntry) const {
        TStepId frozenStep = Max<ui64>();
        if (!tabletEntry->Queue.empty()) {
            TStepId nextStep = tabletEntry->Queue.begin()->second.StepRef->Step;
            // Note: when the next step is activating freezes will be sent later
            if (nextStep <= AcceptedStep) {
                frozenStep = nextStep - 1;
            }
        }

        return frozenStep;
    }

    void AddGranularWatcherTablet(TGranularWatcher* watcher, ui64 tabletId,
            NKikimrTxMediatorTimecast::TEvGranularUpdate& record)
    {
        TTabletEntry* tabletEntry = EnsureTablet(tabletId);

        const TStepId frozenStep = GetFrozenStep(tabletEntry);

        watcher->Tablets[tabletEntry] = frozenStep;
        tabletEntry->Watchers.insert(watcher);

        if (frozenStep != Max<ui64>()) {
            record.AddFrozenTablets(tabletId);
            record.AddFrozenSteps(frozenStep);
        }
    }

    void SendGranularUpdate(TGranularWatcher* watcher,
            std::unique_ptr<TEvMediatorTimecast::TEvGranularUpdate>&& response,
            const TActorContext& ctx)
    {
        // Note: we don't use delivery flags and rely on pipe server notification instead
        auto ev = std::make_unique<IEventHandle>(watcher->ActorId, ctx.SelfID, response.release(), 0, watcher->Cookie);

        // We have a stateful protocol and must ensure messages are not skipped unexpectedly
        // Send it using the same session initial subscription was received from
        if (watcher->SessionId) {
            ev->Rewrite(TEvInterconnect::EvForward, watcher->SessionId);
        }

        ctx.Send(ev.release());
    }

    void SendGranularLatestStepUpdate(const TActorContext& ctx) {
        // We are going to send the new AcceptedStep to all currently known granular watchers
        for (auto& pr : GranularWatchers) {
            TGranularWatcher* watcher = &pr.second;
            Y_ABORT_UNLESS(!watcher->NextUpdate);
            watcher->NextUpdate.reset(new TEvMediatorTimecast::TEvGranularUpdate(Mediator, HashBucket, watcher->SubscriptionId));
            watcher->NextUpdate->Record.SetLatestStep(AcceptedStep);
        }

        // Walk tablets that have steps pending at the new accepted step
        // These tablets become frozen at the previous step
        const TStepId frozenStep = AcceptedStep - 1;
        while (!ActiveTablets.Empty()) {
            TTabletEntry* tabletEntry = ActiveTablets.PopFront();
            if (!tabletEntry->Queue.empty() && tabletEntry->Queue.begin()->first == AcceptedStep) {
                // This tablet is now frozen at the previous step
                // Notify all watchers that are watching this tablet
                // Note: watchers watch tablets that are running at their node,
                // so there is usually only one watcher per running tablet.
                for (TGranularWatcher* watcher : tabletEntry->Watchers) {
                    auto it = watcher->Tablets.find(tabletEntry);
                    Y_ABORT_UNLESS(it != watcher->Tablets.end());
                    // Since this tablet became frozen just now it must not be frozen in the watcher
                    Y_ABORT_UNLESS(it->second == Max<ui64>());
                    it->second = frozenStep;
                    Y_ABORT_UNLESS(watcher->NextUpdate);
                    watcher->NextUpdate->Record.AddFrozenTablets(tabletEntry->TabletId);
                    watcher->NextUpdate->Record.AddFrozenSteps(frozenStep);
                }
            }
        }

        // Send the final update to all watchers
        for (auto& pr : GranularWatchers) {
            TGranularWatcher* watcher = &pr.second;
            Y_ABORT_UNLESS(watcher->NextUpdate);
            SendGranularUpdate(watcher, std::move(watcher->NextUpdate), ctx);
        }
    }

    void FlushUnfreezes(const TActorContext& ctx) {
        if (PendingUnfreezes.empty()) {
            return;
        }
        for (auto* watcher : PendingUnfreezes) {
            SendGranularUpdate(watcher, std::move(watcher->NextUpdate), ctx);
        }
        PendingUnfreezes.clear();
    }

    void Handle(TEvFlushUnfreezes::TPtr&, const TActorContext& ctx) {
        FlushScheduled = false;
        FlushUnfreezes(ctx);
    }

    void QueueUnfreeze(TGranularWatcher* watcher, ui64 tabletId, const TActorContext& ctx) {
        if (!watcher->NextUpdate) {
            watcher->NextUpdate = std::make_unique<TEvMediatorTimecast::TEvGranularUpdate>(
                Mediator, HashBucket, watcher->SubscriptionId);
            watcher->NextUpdate->Record.SetLatestStep(AcceptedStep);
            PendingUnfreezes.insert(watcher);
        }
        watcher->NextUpdate->Record.AddUnfrozenTablets(tabletId);
        if (watcher->NextUpdate->Record.UnfrozenTabletsSize() == TEvTxMediator::TEvCommitTabletStepBatch::MaxTablets) {
            SendGranularUpdate(watcher, std::move(watcher->NextUpdate), ctx);
            PendingUnfreezes.erase(watcher);
        } else if (!FlushScheduled) {
            FlushScheduled = true;
            ctx.Send(ctx.SelfID, NActors::NewEvent<TEvFlushUnfreezes>());
        }
    }

    void SendGranularTabletUpdate(TTabletEntry* tabletEntry, const TActorContext& ctx, bool batchUnfreeze = false) {
        if (tabletEntry->Watchers.empty()) {
            return;
        }

        // Tablet has just confirmed one or more steps
        // Check whether the frozen step for this tablet changed
        const TStepId frozenStep = GetFrozenStep(tabletEntry);

        // Note: watchers watch tablets that are running at their node, so
        // there is usually only one watcher per running tablet.
        for (TGranularWatcher* watcher : tabletEntry->Watchers) {
            auto it = watcher->Tablets.find(tabletEntry);
            Y_ABORT_UNLESS(it != watcher->Tablets.end());
            // Note: frozen step is always less than the current AcceptedStep.
            // In case we don't have any complete steps yet (AcceptedStep==0)
            // none of the tablets have ever been frozen, and we never reported
            // this tablet as frozen before.
            if (it->second != frozenStep) {
                // A tablet cannot unfreeze twice without a new freeze. Flush
                // before changing step, subscription, or sending a new freeze.
                if (batchUnfreeze && frozenStep == Max<ui64>()) {
                    QueueUnfreeze(watcher, tabletEntry->TabletId, ctx);
                    it->second = frozenStep;
                    continue;
                }
                FlushUnfreezes(ctx);
                auto response = std::make_unique<TEvMediatorTimecast::TEvGranularUpdate>(Mediator, HashBucket, watcher->SubscriptionId);
                response->Record.SetLatestStep(AcceptedStep);
                if (frozenStep != Max<ui64>()) {
                    // An updated frozen step for this tablet
                    response->Record.AddFrozenTablets(tabletEntry->TabletId);
                    response->Record.AddFrozenSteps(frozenStep);
                } else {
                    // This tablet is now unfrozen
                    response->Record.AddUnfrozenTablets(tabletEntry->TabletId);
                }
                SendGranularUpdate(watcher, std::move(response), ctx);
                it->second = frozenStep;
            }
        }
    }

    void Handle(TEvMediatorTimecast::TEvGranularWatch::TPtr &ev, const TActorContext &ctx) {
        const auto* msg = ev->Get();
        const ui64 subscriptionId = msg->Record.GetSubscriptionId();
        if (subscriptionId == 0) {
            // Sanity check: ignore an empty subscriptionId
            return;
        }

        TGranularWatcher* watcher = EnsureGranularWatcher(ev->Sender);
        if (subscriptionId <= watcher->SubscriptionId) {
            // Ignore out-of-order messages: subscription id must increase
            return;
        }

        FlushUnfreezes(ctx);
        TGranularServer* server = EnsureGranularServer(ev->Recipient);
        if (watcher->Server != server) {
            // Unlink from the old server
            if (watcher->Server) {
                watcher->Server->Watchers.Remove(watcher);
                watcher->Server = nullptr;
            }
            // Link to the new server
            server->Watchers.PushBack(watcher);
            watcher->Server = server;
        }

        // This is a new subscription, forget old tablets
        for (auto& kv : watcher->Tablets) {
            TTabletEntry* tabletEntry = kv.first;
            tabletEntry->Watchers.erase(watcher);
            if (tabletEntry->Redundant()) {
                ui64 tabletId = tabletEntry->TabletId;
                Tablets.erase(tabletId);
            }
        }
        watcher->Tablets.clear();

        watcher->SubscriptionId = subscriptionId;
        watcher->SessionId = ev->InterconnectSession;
        watcher->Cookie = ev->Cookie;

        auto response = std::make_unique<TEvMediatorTimecast::TEvGranularUpdate>(Mediator, HashBucket, subscriptionId);
        response->Record.SetLatestStep(AcceptedStep);

        // Process new tablet subscriptions
        for (ui64 tabletId : msg->Record.GetTablets()) {
            AddGranularWatcherTablet(watcher, tabletId, response->Record);
        }

        SendGranularUpdate(watcher, std::move(response), ctx);
    }

    void Handle(TEvMediatorTimecast::TEvGranularWatchModify::TPtr &ev, const TActorContext &ctx) {
        auto it = GranularWatchers.find(ev->Sender);
        if (it == GranularWatchers.end()) {
            return;
        }

        TGranularWatcher* watcher = &it->second;

        const auto* msg = ev->Get();
        const ui64 subscriptionId = msg->Record.GetSubscriptionId();

        if (subscriptionId < watcher->SubscriptionId) {
            // Ignore outdated messages
            return;
        }

        FlushUnfreezes(ctx);
        watcher->SubscriptionId = subscriptionId;

        auto response = std::make_unique<TEvMediatorTimecast::TEvGranularUpdate>(Mediator, HashBucket, subscriptionId);
        response->Record.SetLatestStep(AcceptedStep);

        for (ui64 tabletId : msg->Record.GetRemoveTablets()) {
            TTabletEntry* tabletEntry = Tablets.FindPtr(tabletId);
            if (Y_LIKELY(tabletEntry)) {
                watcher->Tablets.erase(tabletEntry);
                tabletEntry->Watchers.erase(watcher);
                if (tabletEntry->Redundant()) {
                    Tablets.erase(tabletId);
                }
            }
        }

        for (ui64 tabletId : msg->Record.GetAddTablets()) {
            AddGranularWatcherTablet(watcher, tabletId, response->Record);
        }

        SendGranularUpdate(watcher, std::move(response), ctx);
    }

    void Handle(TEvTxMediator::TEvServerDisconnected::TPtr &ev, const TActorContext&) {
        auto* msg = ev->Get();

        auto it = GranularServers.find(msg->ServerId);
        if (it == GranularServers.end()) {
            return;
        }

        TGranularServer* server = &it->second;
        while (!server->Watchers.Empty()) {
            TGranularWatcher* watcher = server->Watchers.PopFront();
            watcher->Server = nullptr;
            for (auto& kv : watcher->Tablets) {
                TTabletEntry* tabletEntry = kv.first;
                tabletEntry->Watchers.erase(watcher);
                if (tabletEntry->Redundant()) {
                    ui64 tabletId = tabletEntry->TabletId;
                    Tablets.erase(tabletId);
                }
            }
            TActorId watcherId = watcher->ActorId;
            PendingUnfreezes.erase(watcher);
            GranularWatchers.erase(watcherId);
        }

        GranularServers.erase(it);
    }

    void Die(const TActorContext &ctx) override {
        Pipes->Detach(ctx);
        Pipes.reset();

        TActor::Die(ctx);
    }

    static NTabletPipe::TClientConfig GetPipeClientConfig() {
        NTabletPipe::TClientConfig config;
        config.CheckAliveness = true;
        config.RetryPolicy = {
            .RetryLimitCount = 30,
            .MinRetryTime = TDuration::MilliSeconds(10),
            .MaxRetryTime = TDuration::MilliSeconds(500),
            .BackoffMultiplier = 2,
        };
        return config;
    }

public:
    static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
        return NKikimrServices::TActivity::TX_MEDIATOR_TABLET_QUEUE_ACTOR;
    }

    TTxMediatorTabletQueue(const TActorId &owner, ui64 mediator, ui64 hashRange, ui64 hashBucket)
        : TActor(&TThis::StateFunc)
        , Owner(owner)
        , Mediator(mediator)
        , HashRange(hashRange)
        , HashBucket(hashBucket)
        , PipeFactory(MakeIntrusive<TPipeFactory>())
        , Pipes(NTabletPipe::CreateUnboundedClientCache(GetPipeClientConfig(), PipeFactory))
    {
       Y_UNUSED(HashRange);
    }

    STFUNC(StateFunc) {
        switch (ev->GetTypeRewrite()) {
            HFunc(TEvTxProcessing::TEvPlanStepAccepted, Handle);
            HFunc(TEvTxMediator::TEvCommitTabletStep, Handle);
            HFunc(TEvTxMediator::TEvCommitTabletStepBatch, Handle);
            HFunc(TEvFlushUnfreezes, Handle);
            HFunc(TEvTxMediator::TEvStepPlanComplete, Handle);
            HFunc(TEvTxMediator::TEvOoOTabletStep, Handle);
            HFunc(TEvTxMediator::TEvWatchBucket, Handle);
            HFunc(TEvMediatorTimecast::TEvWatch, Handle);
            CFunc(TEvRunPrewarm::EventType, RunPrewarm);
            CFunc(TEvExpirePrewarm::EventType, ExpirePrewarm);
            HFunc(TEvTabletPipe::TEvClientConnected, Handle);
            HFunc(TEvTabletPipe::TEvClientDestroyed, Handle);
            HFunc(TEvents::TEvUndelivered, Handle);
            HFunc(TEvMediatorTimecast::TEvGranularWatch, Handle);
            HFunc(TEvMediatorTimecast::TEvGranularWatchModify, Handle);
            HFunc(TEvTxMediator::TEvServerDisconnected, Handle);
            CFunc(TEvents::TSystem::Wakeup, DispatchCopyBatch);
            CFunc(TEvents::TSystem::PoisonPill, Die);
        }
    }

private:
    const TActorId Owner;
    const ui64 Mediator;
    const ui64 HashRange;
    const ui64 HashBucket;

    static constexpr size_t MaxPrewarmInFlight = 64;
    static constexpr TDuration PrewarmConnectTimeout = TDuration::Seconds(5);
    TIntrusivePtr<TPipeFactory> PipeFactory;
    std::unique_ptr<NTabletPipe::IClientCache> Pipes;
    TSet<TTabletId> PendingPrewarm;
    THashMap<TTabletId, TPrewarmPipe> IdlePipes;
    bool PrewarmScheduled = false;
    bool ExpiryScheduled = false;

    std::deque<std::pair<TTabletId, TStepId>> DeferredCopies;
    TList<TStepEntry> Steps;
    THashMap<TTabletId, TTabletEntry> Tablets;

    TStepId AcceptedStep = 0;
    TStepId CommitedStep = 0;
    TStepEntry* ActiveStep = nullptr;
    TIntrusiveList<TTabletEntry> ActiveTablets;

    THashSet<TActorId> TimecastWatches;
    ::NMonitoring::TDynamicCounters::TCounterPtr TimecastLagCounter;

    bool FlushScheduled = false;
    THashSet<TGranularWatcher*> PendingUnfreezes;
    THashMap<TActorId, TGranularWatcher> GranularWatchers;
    THashMap<TActorId, TGranularServer> GranularServers;
};

void TTxMediatorTabletQueue::TTabletEntry::MergeOutOfOrder(TStep* sx, TVector<TTx>&& update) {
    // Step transactions are a union from multiple coordinators, and the update
    // is currently unacknowledged transactions from a single coordinator.
    // The update must be a subset of the full transaction list and cannot
    // introduce new transactions out of thin air.
    auto dst = sx->Transactions.begin();
    auto src = update.begin();
    bool subset = true;
    while (dst != sx->Transactions.end() && src != update.end()) {
        if (dst->TxId < src->TxId) {
            ++dst;
            continue;
        }
        if (Y_UNLIKELY(dst->TxId != src->TxId)) {
            subset = false;
            ++src;
            continue;
        }
        dst->AckTo = src->AckTo;
        ++dst;
        ++src;
    }
    if (Y_UNLIKELY(!subset) || Y_UNLIKELY(src != update.end())) {
        // Coordinators shouldn't add new transactions to existing steps, so we
        // complain. Even if that happens, however, it's ok for us to send
        // those transactions later, or never. Currently we don't.
        YDB_LOG_CRIT_COMP(NKikimrServices::TX_MEDIATOR_TABLETQUEUE, "Received out-of-order step for tablet with transactions which are not a subset of previously received",
            {"step", sx->StepRef->Step},
            {"tabletId", TabletId},
            {"updateTxIds", TTx::DumpTxIds(update)},
            {"txIds", TTx::DumpTxIds(sx->Transactions)});
    }
}

}

IActor* CreateTxMediatorTabletQueue(const TActorId& owner, ui64 mediator, ui64 hashRange, ui64 hashBucket) {
    return new NTxMediator::TTxMediatorTabletQueue(owner, mediator, hashRange, hashBucket);
}

}
