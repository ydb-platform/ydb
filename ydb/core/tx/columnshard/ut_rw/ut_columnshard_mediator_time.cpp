#include <ydb/core/testlib/actors/block_events.h>
#include <ydb/core/tx/columnshard/columnshard.h>
#include <ydb/core/tx/columnshard/hooks/testing/controller.h>
#include <ydb/core/tx/columnshard/mediator_time/mediator_time.h>
#include <ydb/core/tx/columnshard/test_helper/columnshard_ut_common.h>
#include <ydb/core/tx/time_cast/time_cast.h>
#include <ydb/core/tx/tx_processing.h>

namespace NKikimr {

using namespace NColumnShard;
using namespace NTxUT;

Y_UNIT_TEST_SUITE(TColumnShardMediatorTime) {
    const ui64 TableId = 1;

    Y_UNIT_TEST(FirstRegistrationBecomesReadyOnce) {
        TTestBasicRuntime runtime;
        TTester::Setup(runtime);
        const auto sender = runtime.AllocateEdgeActor();
        TMediatorTime time(TTestTxConfig::TxTablet0);
        UNIT_ASSERT(!time.Ready());
        const bool readyBeforeReply = runtime.RunCall([&] {
            const auto ctx = TActivationContext::ActorContextFor(sender);
            time.Register({}, ctx);
            return time.TryBecomeReady(ctx);
        });
        UNIT_ASSERT(!readyBeforeReply);
        auto reply = runtime.GrabEdgeEvent<TEvMediatorTimecast::TEvRegisterTabletResult>(sender, TDuration::Seconds(10));
        UNIT_ASSERT(reply);
        const bool becameReadyAgain = runtime.RunCall([&] {
            const auto ctx = TActivationContext::ActorContextFor(sender);
            time.OnRegistered(reply->Get()->Entry);
            UNIT_ASSERT(time.TryBecomeReady(ctx));
            UNIT_ASSERT(time.Ready());
            return time.TryBecomeReady(ctx);
        });
        UNIT_ASSERT(!becameReadyAgain);
    }

    TActorId ReplyToRegistrationAndWaitForStep(
        TTestBasicRuntime & runtime, const TActorId& proxy, const TIntrusivePtr<TMediatorTimecastSharedEntry>& mediatorStep, ui64 targetStep) {
        auto registration = runtime.GrabEdgeEvent<TEvMediatorTimecast::TEvRegisterTablet>(proxy, TDuration::Seconds(10));
        UNIT_ASSERT(registration);
        const auto tabletId = registration->Get()->TabletId;
        const auto shard = registration->Sender;
        runtime.Send(
            shard, proxy, new TEvMediatorTimecast::TEvRegisterTabletResult(tabletId, new TMediatorTimecastEntry(mediatorStep, mediatorStep)));

        auto subscription = runtime.GrabEdgeEvent<TEvMediatorTimecast::TEvSubscribeReadStep>(proxy, TDuration::Seconds(10));
        UNIT_ASSERT(subscription);
        runtime.Send(shard, proxy, new TEvMediatorTimecast::TEvSubscribeReadStepResult(subscription->Get()->CoordinatorId, 0, targetStep,
                                       new TMediatorTimecastReadStep(targetStep)));
        auto wait = runtime.GrabEdgeEvent<TEvMediatorTimecast::TEvWaitPlanStep>(proxy, TDuration::Seconds(10));
        UNIT_ASSERT(wait);
        UNIT_ASSERT_VALUES_EQUAL(wait->Get()->PlanStep, targetStep);
        return shard;
    }

    Y_UNIT_TEST(AcceptsPlanStepWhileCatchingUp) {
        auto csControllerGuard = NYDBTest::TControllers::RegisterCSControllerGuard<NYDBTest::NColumnShard::TController>();
        TTestBasicRuntime runtime;
        TTester::Setup(runtime);
        auto sender = runtime.AllocateEdgeActor();
        const TestTableDescription table;
        Y_UNUSED(PrepareTablet(runtime, TableId, table.Schema, table.Pk.size(), table.Standalone));

        const ui64 txId = 11;
        const auto targetStep = ProposeSchemaTx(
            runtime, sender, TTestSchema::CreateTableTxBody(TableId + 1, table.Standalone, table.Schema, table.Pk, {}, /*generation=*/1), txId)
                                    .Val();

        const auto proxy = runtime.AllocateEdgeActor();
        runtime.RegisterService(MakeMediatorTimecastProxyID(), proxy);
        const ui64 tabletId = TTestTxConfig::TxTablet0;
        RebootTablet(runtime, tabletId, sender);
        auto mediatorStep = MakeIntrusive<TMediatorTimecastSharedEntry>();
        const auto shard = ReplyToRegistrationAndWaitForStep(runtime, proxy, mediatorStep, targetStep);

        const auto mediator = runtime.AllocateEdgeActor();
        auto plan = MakeHolder<TEvTxProcessing::TEvPlanStep>(targetStep, 0, tabletId);
        plan->Record.AddTransactions()->SetTxId(txId);
        runtime.Send(shard, mediator, plan.Release());
        auto accepted = runtime.GrabEdgeEvent<TEvTxProcessing::TEvPlanStepAccepted>(mediator, TDuration::Seconds(10));
        UNIT_ASSERT(accepted);
        UNIT_ASSERT_VALUES_EQUAL(accepted->Get()->Record.GetStep(), targetStep);
        UNIT_ASSERT_VALUES_EQUAL(accepted->Get()->Record.GetTabletId(), tabletId);
    }

    Y_UNIT_TEST(CatchUpUnsubscribesFromAllCoordinatorsWhenReady) {
        TTestBasicRuntime runtime;
        TTester::Setup(runtime);
        const auto sender = runtime.AllocateEdgeActor();
        TMediatorTime time(TTestTxConfig::TxTablet0);
        NKikimrSubDomains::TProcessingParams params;
        params.AddCoordinators(1);
        params.AddCoordinators(2);
        UNIT_ASSERT(!runtime.RunCall([&] {
            const auto ctx = TActivationContext::ActorContextFor(sender);
            time.RegisterAndStartCatchUp(params, ctx);
            return time.TryBecomeReady(ctx);
        }));

        auto registration = runtime.GrabEdgeEvent<TEvMediatorTimecast::TEvRegisterTabletResult>(sender, TDuration::Seconds(10));
        UNIT_ASSERT(registration);
        auto firstReply = runtime.GrabEdgeEvent<TEvMediatorTimecast::TEvSubscribeReadStepResult>(sender, TDuration::Seconds(10));
        UNIT_ASSERT(firstReply);
        TBlockEvents<TEvMediatorTimecast::TEvUnsubscribeReadStep> unsubscribeAll(runtime, [&](const auto& ev) {
            return ev->Sender == sender && ev->Get()->CoordinatorId == 0;
        });
        UNIT_ASSERT(runtime.RunCall([&] {
            const auto ctx = TActivationContext::ActorContextFor(sender);
            time.OnNextReadStep(firstReply->Get()->CoordinatorId, firstReply->Get()->NextReadStep, ctx);
            UNIT_ASSERT(!time.TryBecomeReady(ctx));
            time.OnRegistered(registration->Get()->Entry);
            return time.TryBecomeReady(ctx);
        }));
        runtime.WaitFor("unsubscribe from all coordinators", [&] {
            return !unsubscribeAll.empty();
        }, TDuration::Seconds(1));
    }
}

}   // namespace NKikimr
