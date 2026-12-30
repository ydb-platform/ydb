#include "mediator_impl.h"

#include <ydb/core/base/appdata.h>
#include <ydb/core/base/tabletid.h>
#include <ydb/core/base/tx_processing.h>
#include <ydb/library/actors/core/hfunc.h>
#include <ydb/core/tx/time_cast/time_cast.h>

#include <util/generic/hash.h>
#include <util/string/builder.h>

namespace NKikimr {
namespace NTxMediator {

    class TTxMediatorExecQueue : public TActor<TTxMediatorExecQueue> {
        using TBatch = TEvTxMediator::TEvCommitTabletStepBatch;

        struct TBucket {
            TActorId ActiveActor;
            std::unique_ptr<TBatch> Pending;

            void Flush(const TActorContext& ctx) {
                if (Pending) {
                    ctx.Send(ActiveActor, Pending.release());
                }
            }
        };

        const TActorId Owner;
        const ui64 MediatorId;
        const ui64 HashRange;

        TTimeCastBuckets BucketSelector;
        TVector<TBucket> Buckets;

        TBucket& SelectBucket(TTabletId tablet) {
            const ui32 bucketIdx = BucketSelector.Select(tablet);
            Y_DEBUG_ABORT_UNLESS(bucketIdx < Buckets.size());
            return Buckets[bucketIdx];
        }

        template<typename TEv>
        void SendStepToBucket(TTabletId tablet, TStepId step, TVector<TTx> &tx, const TActorContext &ctx, bool batch = false) {
            TBucket &bucket = SelectBucket(tablet);
            Sort(tx.begin(), tx.end(), TTx::TCmpOrderId());

            YDB_LOG_DEBUG_CTX_COMP(ctx, NKikimrServices::TX_MEDIATOR_PRIVATE, "Mediator exec queue",
                {"mediatorId", MediatorId},
                {"step", step},
                {"forTablet", tablet},
                {"txIds", TTx::DumpTxIds(tx)},
                {"marker", "M2"});

            YDB_LOG_DEBUG_CTX_COMP(ctx, NKikimrServices::TX_MEDIATOR_EXEC_QUEUE, "SEND Ev",
                {"actor", ctx.SelfID},
                {"mediatorId", MediatorId},
                {"to", bucket.ActiveActor},
                {"step", step},
                {"forTablet", tablet},
                {"txIds", TTx::DumpTxIds(tx)},
                {"marker", "M3"});
            if (batch) {
                if (!bucket.Pending) {
                    bucket.Pending = NActors::MakeEventUnique<TBatch>(step);
                }
                bucket.Pending->Tablets.push_back({tablet, std::move(tx)});
                if (bucket.Pending->Tablets.size() == TBatch::MaxTablets) {
                    bucket.Flush(ctx);
                }
            } else {
                ctx.Send(bucket.ActiveActor, NActors::NewEvent<TEv>(step, tablet, tx));
            }
        }

        void Die(const TActorContext &ctx) override {
            for (const TBucket &bucket : Buckets)
                ctx.Send(bucket.ActiveActor, new TEvents::TEvPoisonPill());
            Buckets.clear();
            return TActor::Die(ctx);
        }

        void Handle(TEvTxMediator::TEvCommitStep::TPtr &ev, const TActorContext &ctx) {
            TEvTxMediator::TEvCommitStep *msg = ev->Get();
            TMediateStep *step = msg->MediateStep.Get();

            const ui32 totalCoordinators = step->Steps.size();

            YDB_LOG_DEBUG_CTX_COMP(ctx, NKikimrServices::TX_MEDIATOR_EXEC_QUEUE, "HANDLE TEvCommitStep",
                {"actor", ctx.SelfID},
                {"mediatorId", MediatorId},
                {"step", step->ToString()},
                {"marker", "M1"});

            size_t affectedEntries = 0;
            for (ui32 i = 0; i != totalCoordinators; ++i) {
                TCoordinatorStep &coord = *step->Steps[i];
                affectedEntries += coord.TabletsToTransaction.size();
                Sort(coord.TabletsToTransaction.begin(), coord.TabletsToTransaction.end(), TCoordinatorStep::TabletToTransactionCmp());
            }

            // Avoid buffering ordinary small steps. Recovery requests always
            // use the separate out-of-order path, even for large transactions.
            const bool batch = affectedEntries >= 32 && AppData(ctx)->FeatureFlags.GetEnableMediatorStepBatching();
            ui64 activeTablet = Max<ui64>();
            ui64 lookupTablet = Max<ui64>();

            TVector<ui64> readPositions(totalCoordinators, 0);
            TVector<TTx> currentTx;

            do {
                for (ui64 ci = 0; ci != totalCoordinators; ++ci) {
                    ui64 &readPos = readPositions[ci];
                    TCoordinatorStep &coord = *step->Steps[ci];

                    const ui64 tttsize = coord.TabletsToTransaction.size();
                    while (readPos < tttsize) {
                        const std::pair<TTabletId, std::size_t> &x = coord.TabletsToTransaction[readPos];
                        if (x.first != activeTablet)
                            break;

                        currentTx.emplace_back(coord.Transactions[x.second]);
                        ++readPos;
                    }

                    if (readPos < tttsize) {
                        const std::pair<TTabletId, std::size_t> &x = coord.TabletsToTransaction[readPos];
                        if (x.first < lookupTablet)
                            lookupTablet = x.first;
                    }
                }

                if (activeTablet != Max<ui64>()) {
                    SendStepToBucket<TEvTxMediator::TEvCommitTabletStep>(activeTablet, step->To, currentTx, ctx, batch);
                }

                activeTablet = lookupTablet;
                lookupTablet = Max<ui64>();
                currentTx.clear();
            } while (activeTablet != Max<ui64>());

            for (TBucket &bucket : Buckets) {
                // StepPlanComplete advances timecast. All participants of this
                // bucket must precede it in the same mailbox.
                bucket.Flush(ctx);
                YDB_LOG_DEBUG_CTX_COMP(ctx, NKikimrServices::TX_MEDIATOR_EXEC_QUEUE, "SEND TEvStepPlanComplete to bucket.ActiveActor",
                    {"actor", ctx.SelfID},
                    {"mediatorId", MediatorId},
                    {"to", bucket.ActiveActor},
                    {"step", step->To});
                ctx.Send(bucket.ActiveActor, NActors::NewEvent<TEvTxMediator::TEvStepPlanComplete>(step->To));
            }
        }

        void Handle(TEvTxMediator::TEvRequestLostAcks::TPtr &ev, const TActorContext &ctx) {
            TEvTxMediator::TEvRequestLostAcks *msg = ev->Get();
            TCoordinatorStep *step = msg->CoordinatorStep.Get();
            const TActorId &ackTo = msg->AckTo;
            YDB_LOG_DEBUG_CTX_COMP(ctx, NKikimrServices::TX_MEDIATOR_EXEC_QUEUE, "HANDLE TEvRequestLostAcks",
                {"actor", ctx.SelfID},
                {"mediatorId", MediatorId},
                {"step", step->ToString()},
                {"ackTo", ackTo});

            Sort(step->TabletsToTransaction.begin(), step->TabletsToTransaction.end(), TCoordinatorStep::TabletToTransactionCmp());

            TVector<TTx> currentTx;
            TTabletId activeTablet = 0;

            for (TVector<std::pair<TTabletId, std::size_t>>::const_iterator it = step->TabletsToTransaction.begin(), end = step->TabletsToTransaction.end(); it != end; ++it) {
                if (activeTablet != it->first) {
                    if (activeTablet)
                        SendStepToBucket<TEvTxMediator::TEvOoOTabletStep>(activeTablet, step->Step, currentTx, ctx);
                    activeTablet = it->first;
                    currentTx.clear();
                }

                currentTx.emplace_back(step->Transactions[it->second]);
                currentTx.back().AckTo = ackTo;
            }

            if (activeTablet)
                SendStepToBucket<TEvTxMediator::TEvOoOTabletStep>(activeTablet, step->Step, currentTx, ctx);
        }

        void Handle(TEvMediatorTimecast::TEvWatch::TPtr &ev, const TActorContext &ctx) {
            const NKikimrTxMediatorTimecast::TEvWatch &record = ev->Get()->Record;
            // todo: check config coherence
            const TActorId &sender = ev->Sender;
            const TActorId &server = ev->Recipient;
            YDB_LOG_DEBUG_CTX_COMP(ctx, NKikimrServices::TX_MEDIATOR_EXEC_QUEUE, "HANDLE TEvWatch",
                {"actor", ctx.SelfID},
                {"mediatorId", MediatorId});

            if (record.PrewarmTabletIdsSize()) {
                // Older mediators see an empty watch and do nothing.
                if (record.BucketSize() || record.PrewarmTabletIdsSize() > TEvMediatorTimecast::TEvWatch::MaxPrewarmTabletIds) {
                    return;
                }
                THashMap<ui32, std::unique_ptr<TEvMediatorTimecast::TEvWatch>> hints;
                for (ui64 tablet : record.GetPrewarmTabletIds()) {
                    if (!HiveUidFromTabletID(tablet) || IsReservedTabletId(tablet)
                            || tablet >= BridgeGroupFenceTabletId || tablet == MediatorId) {
                        continue;
                    }
                    auto& hint = hints[BucketSelector.Select(tablet)];
                    if (!hint) {
                        hint = std::make_unique<TEvMediatorTimecast::TEvWatch>();
                    }
                    hint->Record.AddPrewarmTabletIds(tablet);
                }
                for (auto& [bucket, hint] : hints) {
                    ctx.Send(Buckets[bucket].ActiveActor, hint.release());
                }
                return;
            }

            for (ui32 bucketIdx : record.GetBucket()) {
                YDB_LOG_DEBUG_CTX_COMP(ctx, NKikimrServices::TX_MEDIATOR_EXEC_QUEUE, "SEND TEvWatchBucket to bucket.ActiveActor",
                    {"actor", ctx.SelfID},
                    {"mediatorId", MediatorId},
                    {"to", Buckets[bucketIdx].ActiveActor});
                ctx.Send(Buckets[bucketIdx].ActiveActor, NActors::NewEvent<TEvTxMediator::TEvWatchBucket>(sender, server));
            }
        }

        void Handle(TEvMediatorTimecast::TEvGranularWatch::TPtr &ev, const TActorContext &ctx) {
            const auto &record = ev->Get()->Record;
            const ui32 bucketIdx = record.GetBucket();

            YDB_LOG_DEBUG_CTX_COMP(ctx, NKikimrServices::TX_MEDIATOR_EXEC_QUEUE, "HANDLE TEvGranularWatch",
                {"actor", ctx.SelfID},
                {"mediatorId", MediatorId},
                {"from", ev->Sender},
                {"bucket", bucketIdx});

            if (bucketIdx < Buckets.size()) {
                ev->Rewrite(ev->GetTypeRewrite(), Buckets[bucketIdx].ActiveActor);
                ctx.Send(ev.Release());
            }
        }

        void Handle(TEvMediatorTimecast::TEvGranularWatchModify::TPtr &ev, const TActorContext &ctx) {
            const auto &record = ev->Get()->Record;
            const ui32 bucketIdx = record.GetBucket();

            YDB_LOG_DEBUG_CTX_COMP(ctx, NKikimrServices::TX_MEDIATOR_EXEC_QUEUE, "HANDLE TEvGranularWatchModify",
                {"actor", ctx.SelfID},
                {"mediatorId", MediatorId},
                {"from", ev->Sender},
                {"bucket", bucketIdx});

            if (bucketIdx < Buckets.size()) {
                ev->Rewrite(ev->GetTypeRewrite(), Buckets[bucketIdx].ActiveActor);
                ctx.Send(ev.Release());
            }
        }

        void Handle(TEvTxMediator::TEvServerDisconnected::TPtr &ev, const TActorContext &ctx) {
            const auto* msg = ev->Get();

            YDB_LOG_DEBUG_CTX_COMP(ctx, NKikimrServices::TX_MEDIATOR_EXEC_QUEUE, "HANDLE TEvServerDisconnected",
                {"actor", ctx.SelfID},
                {"mediatorId", MediatorId},
                {"server", msg->ServerId});

            // Broadcast to buckets
            for (const TBucket &bucket : Buckets) {
                ctx.Send(bucket.ActiveActor, NActors::NewEvent<TEvTxMediator::TEvServerDisconnected>(msg->ServerId));
            }
        }

        void Bootstrap(const TActorContext &ctx) {
            Buckets.resize(BucketSelector.Buckets());
            for (ui32 bucketIdx = 0; bucketIdx < Buckets.size(); ++bucketIdx)
                Buckets[bucketIdx].ActiveActor = ctx.Register(CreateTxMediatorTabletQueue(ctx.SelfID, MediatorId, 1, bucketIdx), TMailboxType::ReadAsFilled);
        }

    public:
        static constexpr NKikimrServices::TActivity::EType ActorActivityType() {
            return NKikimrServices::TActivity::TX_MEDIATOR_EXECUTE_QUEUE_ACTOR;
        }

        TTxMediatorExecQueue(const TActorId &owner, ui64 mediator, ui64 hashRange, ui32 timecastBuckets)
            : TActor(&TThis::StateWork)
            , Owner(owner)
            , MediatorId(mediator)
            , HashRange(hashRange)
            , BucketSelector(timecastBuckets)
        {
            Y_UNUSED(HashRange);
        }

        TAutoPtr<IEventHandle> AfterRegister(const TActorId &self, const TActorId& parentId) override {
            Y_UNUSED(parentId);
            return IEventHandle::Create(self, self, NActors::NewEvent<TEvents::TEvBootstrap>());
        }

        STFUNC(StateWork) {
            switch (ev->GetTypeRewrite()) {
                HFunc(TEvTxMediator::TEvCommitStep, Handle);
                HFunc(TEvTxMediator::TEvRequestLostAcks, Handle);
                HFunc(TEvMediatorTimecast::TEvWatch, Handle);
                HFunc(TEvMediatorTimecast::TEvGranularWatch, Handle);
                HFunc(TEvMediatorTimecast::TEvGranularWatchModify, Handle);
                HFunc(TEvTxMediator::TEvServerDisconnected, Handle);
                CFunc(TEvents::TSystem::PoisonPill, Die);
                CFunc(TEvents::TSystem::Bootstrap, Bootstrap);
            }
        }
    };
}

IActor* CreateTxMediatorExecQueue(const TActorId &owner, ui64 mediator, ui64 hashRange, ui32 timecastBuckets) {
    return new NTxMediator::TTxMediatorExecQueue(owner, mediator, hashRange, timecastBuckets);
}

}
