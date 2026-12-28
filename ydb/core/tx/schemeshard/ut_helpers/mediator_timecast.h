#pragma once

#include <ydb/core/testlib/basics/runtime.h>
#include <ydb/core/tx/time_cast/time_cast.h>
#include <ydb/core/tx/datashard/datashard.h>
#include <ydb/core/tx/tx_proxy/proxy.h>

#include <memory>
#include <tuple>

namespace NSchemeShardUT_Private {

using namespace NKikimr;

// Keep the returned observer handles alive until the test finishes.
[[nodiscard]] inline auto AdvanceFakeMediatorSteps(TTestActorRuntime& runtime) {
    // The fake proxy has no mediator producing updates. Advance only backfill
    // tablets and notify their pending subscriptions.
    struct TTablet {
        TActorId RequestedActor;
        bool RegistrationPending = false;
        TActorId RegisteredActor;
        TActorId Proxy;
        TMediatorTimecastEntry::TCPtr Original;
        TMediatorTimecastSharedEntry::TPtr Entry;
        THashMap<TActorId, ui64> PendingWaits;
        THashSet<ui64> GeneratedBuilds;
    };
    auto tablets = std::make_shared<THashMap<ui64, TTablet>>();
    auto transactions = std::make_shared<THashMap<ui64, THashSet<ui64>>>();
    const auto sender = runtime.AllocateEdgeActor();
    auto requests = runtime.AddObserver<TEvMediatorTimecast::TEvRegisterTablet>([tablets](const auto& event) {
        auto& tablet = (*tablets)[event->Get()->TabletId];
        tablet.RequestedActor = event->Sender;
        tablet.RegistrationPending = true;
    });

    auto registrations = runtime.AddObserver([&runtime, sender, tablets](TAutoPtr<IEventHandle>& event) {
        if (event->GetTypeRewrite() != TEvMediatorTimecast::TEvRegisterTabletResult::EventType) {
            return;
        }
        const auto* result = event->Get<TEvMediatorTimecast::TEvRegisterTabletResult>();
        const ui64 tabletId = result->TabletId;
        auto& tablet = (*tablets)[tabletId];
        if (tablet.RequestedActor && tablet.RequestedActor != event->GetRecipientRewrite()) {
            return; // A late reply cannot replace the current incarnation, even before its first generated scan.
        }
        tablet.RegistrationPending = false;
        tablet.RegisteredActor = event->GetRecipientRewrite();
        tablet.Proxy = event->Sender;
        tablet.Original = result->Entry;
        if (!tablet.Entry) {
            return; // Preserve ordinary tablets' original registration and readiness.
        }
        tablet.Entry->Set(Max(tablet.Entry->Get(), result->Entry->Get(tabletId)));
        ui64 pendingStep = 0;
        const auto waiter = tablet.PendingWaits.find(tablet.RegisteredActor);
        if (waiter != tablet.PendingWaits.end()) {
            pendingStep = waiter->second;
            tablet.Entry->Set(Max(tablet.Entry->Get(), pendingStep));
        }
        tablet.PendingWaits.clear();
        event.Reset(new IEventHandle(event->GetRecipientRewrite(), event->Sender,
            new TEvMediatorTimecast::TEvRegisterTabletResult(tabletId,
                new TMediatorTimecastEntry(tablet.Entry, tablet.Entry)), event->Flags, event->Cookie));
        if (pendingStep) {
            // Queue behind this result so DataShard installs Entry before receiving Notify.
            runtime.Send(new IEventHandle(tablet.RegisteredActor, sender,
                new TEvMediatorTimecast::TEvNotifyPlanStep(tabletId, pendingStep)), 0, true);
        }
    });

    auto scans = runtime.AddObserver<TEvDataShard::TEvBuildIndexCreateRequest>([&runtime, tablets](const auto& event) {
        const auto& request = event->Get()->Record;
        bool generated = false;
        for (const auto& column : request.GetColumnBuildSettings().Getcolumn()) {
            generated |= column.HasGeneratedProgram();
        }
        if (!generated) {
            return;
        }
        auto& tablet = (*tablets)[request.GetTabletId()];
        tablet.GeneratedBuilds.insert(request.GetId());
        if (tablet.Entry) {
            return;
        }
        tablet.Entry = new TMediatorTimecastSharedEntry;
        if (!tablet.Original) {
            return; // A latest-version scan may not have registered with timecast yet.
        }
        tablet.Entry->Set(tablet.Original->Get(request.GetTabletId()));
        if (tablet.RegistrationPending) {
            return; // Rebind only when the current incarnation's real registration result arrives.
        }
        runtime.Send(new IEventHandle(tablet.RegisteredActor, tablet.Proxy,
            new TEvMediatorTimecast::TEvRegisterTabletResult(request.GetTabletId(),
                new TMediatorTimecastEntry(tablet.Entry, tablet.Entry))));
    });

    auto schemeProposals = runtime.AddObserver<TEvDataShard::TEvProposeTransaction>([transactions, tablets](const auto& event) {
        const auto& record = event->Get()->Record;
        if (record.GetTxKind() != NKikimrTxDataShard::TX_KIND_SCHEME) {
            return;
        }
        NKikimrTxDataShard::TFlatSchemeTransaction tx;
        if (!tx.ParseFromString(record.GetTxBody()) || !tx.HasFinalizeBuildIndex()
            || tx.GetFinalizeBuildIndex().GetBuildColumnIds().empty()) {
            return;
        }
        for (const auto& [tabletId, tablet] : *tablets) {
            const auto actor = tablet.RequestedActor ? tablet.RequestedActor : tablet.RegisteredActor;
            if (tablet.Entry && actor == event->GetRecipientRewrite()
                && tablet.GeneratedBuilds.contains(tx.GetFinalizeBuildIndex().GetBuildIndexId())) {
                (*transactions)[record.GetTxId()].insert(tabletId);
            }
        }
    });

    auto waits = runtime.AddObserver<TEvMediatorTimecast::TEvWaitPlanStep>([&runtime, sender, tablets](const auto& event) {
        const auto& request = *event->Get();
        const auto it = tablets->find(request.TabletId);
        if (it == tablets->end() || !it->second.Entry) {
            return;
        }
        auto& tablet = it->second;
        if (tablet.RequestedActor && tablet.RequestedActor != event->Sender) {
            return; // Ignore waits sent by an obsolete shard actor.
        }
        if (tablet.RegistrationPending || !tablet.Original || tablet.RegisteredActor != event->Sender) {
            auto& step = tablet.PendingWaits[event->Sender];
            step = Max(step, request.PlanStep);
            return;
        }
        tablet.Entry->Set(Max(tablet.Entry->Get(), request.PlanStep));
        runtime.Send(new IEventHandle(event->Sender, sender,
            new TEvMediatorTimecast::TEvNotifyPlanStep(request.TabletId, request.PlanStep)));
    });

    auto proposals = runtime.AddObserver<TEvTxProxy::TEvProposeTransaction>([tablets, transactions](const auto& event) {
        auto* tx = event->Get()->Record.MutableTransaction();
        const auto transaction = transactions->find(tx->GetTxId());
        if (transaction == transactions->end()) {
            return;
        }
        for (const auto& affected : tx->GetAffectedSet()) {
            const auto it = tablets->find(affected.GetTabletId());
            if (it != tablets->end() && transaction->second.contains(affected.GetTabletId()) && it->second.Entry->Get()) {
                tx->SetMinStep(Max(tx->GetMinStep(), it->second.Entry->Get() + 1));
            }
        }
    });

    return std::make_tuple(std::move(requests), std::move(registrations), std::move(scans), std::move(schemeProposals),
        std::move(waits), std::move(proposals));
}

} // namespace NSchemeShardUT_Private
