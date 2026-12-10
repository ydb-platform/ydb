#pragma once

#include <ydb/core/testlib/basics/runtime.h>
#include <ydb/core/tx/time_cast/time_cast.h>
#include <ydb/core/tx/tx_proxy/proxy.h>

#include <memory>
#include <tuple>

namespace NSchemeShardUT_Private {

using namespace NKikimr;

// Keep the returned observer handles alive until the test finishes.
[[nodiscard]] inline auto AdvanceFakeMediatorSteps(TTestActorRuntime& runtime) {
    // The fake timecast ignores WaitPlanStep. Advance its shared entry and send
    // the notification that also releases the DataShard's pending subscription.
    auto observedStep = std::make_shared<ui64>(0);
    auto entries = std::make_shared<THashMap<ui64, TMediatorTimecastSharedEntry::TPtr>>();
    const auto sender = runtime.AllocateEdgeActor();
    auto registrations = runtime.AddObserver([entries](TAutoPtr<IEventHandle>& event) {
        if (event->GetTypeRewrite() != TEvMediatorTimecast::TEvRegisterTabletResult::EventType) {
            return;
        }
        const auto* result = event->Get<TEvMediatorTimecast::TEvRegisterTabletResult>();
        const ui64 tabletId = result->TabletId;
        auto& entry = (*entries)[tabletId];
        if (!entry) {
            entry = new TMediatorTimecastSharedEntry;
        }
        entry->Set(Max(entry->Get(), result->Entry->Get(tabletId)));
        event.Reset(new IEventHandle(event->GetRecipientRewrite(), event->Sender,
            new TEvMediatorTimecast::TEvRegisterTabletResult(tabletId,
                new TMediatorTimecastEntry(entry, entry)), event->Flags, event->Cookie));
    });
    auto waits = runtime.AddObserver<TEvMediatorTimecast::TEvWaitPlanStep>(
        [&runtime, sender, observedStep, entries](const auto& event) {
            const auto& request = *event->Get();
            *observedStep = Max(*observedStep, request.PlanStep);
            auto it = entries->find(request.TabletId);
            if (it == entries->end()) {
                return;
            }
            const auto& entry = it->second;
            entry->Set(Max(entry->Get(), request.PlanStep));
            runtime.Send(new IEventHandle(event->Sender, sender,
                new TEvMediatorTimecast::TEvNotifyPlanStep(request.TabletId, request.PlanStep)));
        });
    auto proposals = runtime.AddObserver<TEvTxProxy::TEvProposeTransaction>(
        [observedStep](const auto& event) {
            if (*observedStep) {
                auto* tx = event->Get()->Record.MutableTransaction();
                tx->SetMinStep(Max(tx->GetMinStep(), *observedStep + 1));
            }
        });
    return std::make_tuple(std::move(registrations), std::move(waits), std::move(proposals));
}

} // namespace NSchemeShardUT_Private
