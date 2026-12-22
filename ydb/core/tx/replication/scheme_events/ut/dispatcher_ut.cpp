#include "mocks.h"

#include <ydb/core/testlib/basics/appdata.h>
#include <ydb/core/testlib/basics/runtime.h>
#include <ydb/core/tx/replication/scheme_events/controls.h>
#include <ydb/core/tx/replication/scheme_events/dispatcher.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>

namespace NKikimr::NReplication::NSchemeEvents {

using namespace NTesting;

namespace {

struct TEvHandled : public NActors::TEventLocal<TEvHandled, EventSpaceBegin(NActors::TEvents::ES_USERSPACE) + 512> {
    explicit TEvHandled(TResponse response)
        : Response(std::move(response))
    {
    }

    TResponse Response;
};

class THandleActor final : public NActors::TActorBootstrapped<THandleActor> {
public:
    THandleActor(
        NActors::TActorId replyTo,
        const TSchemeEventControls& controls,
        NKikimrScheme::TTxEvent txEvent,
        THandleContext ctx)
        : ReplyTo(replyTo)
        , Dispatcher(controls)
        , TxEvent(std::move(txEvent))
        , Ctx(std::move(ctx))
    {
    }

    void Bootstrap() {
        Become(&TThis::StateWork);
        Run();
    }

private:
    STFUNC(StateWork) {
        Y_UNUSED(ev);
    }

    void Run() {
        auto response = co_await Dispatcher.Handle(TxEvent, Ctx);
        Send(ReplyTo, new TEvHandled(std::move(response)));
        PassAway();
    }

    const NActors::TActorId ReplyTo;
    const TDispatcher Dispatcher;
    const NKikimrScheme::TTxEvent TxEvent;
    const THandleContext Ctx;
};

class TDispatcherFixture : public NUnitTest::TBaseFixture {
public:
    void SetUp(NUnitTest::TTestContext&) override {
        Runtime.Initialize(TAppPrepare().Unwrap());
        Runtime.SetScheduledEventFilter([](auto&&, auto&&, auto&&, auto&&) {
            return false;
        });
        Controls.Register(Icb);
    }

    TResponse Dispatch(const NKikimrScheme::TTxEvent& txEvent) {
        const auto sender = Runtime.AllocateEdgeActor();
        Runtime.Register(new THandleActor(sender, Controls, txEvent, THandleContext{
            .SchemeCache = SchemeCache,
            .SchemeShard = SchemeShard,
            .EventsBuffer = EventsBuffer,
        }));
        return Runtime.GrabEdgeEvent<TEvHandled>(sender)->Get()->Response;
    }

    TTestBasicRuntime Runtime;
    TIntrusivePtr<TControlBoard> Icb = MakeIntrusive<TControlBoard>();
    TSchemeEventControls Controls;
    const std::shared_ptr<TSchemeCacheClientMock> SchemeCache = std::make_shared<TSchemeCacheClientMock>();
    const std::shared_ptr<TSchemeShardClientMock> SchemeShard = std::make_shared<TSchemeShardClientMock>();
    const std::shared_ptr<TEventsBuffer> EventsBuffer = std::make_shared<TEventsBuffer>();
};

}

Y_UNIT_TEST_SUITE_F(TSchemeEventDispatcherTest, TDispatcherFixture) {
    Y_UNIT_TEST(ShouldRegisterUpsertedWithOwnerAndAclWhenResourcePoolIsCreated) {
        // given
        SchemeCache->Results.Push(MakePoolEntry("5"));

        // when
        const auto response = Dispatch(MakeTxEvent(7, NSchemeShard::TxCreateResourcePool));

        // then
        UNIT_ASSERT(std::holds_alternative<TOk>(response));
        const auto events = EventsBuffer->ExtractEvents();
        UNIT_ASSERT_VALUES_EQUAL(events.size(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(GetQueryLimit(events[0]), "5");
        UNIT_ASSERT_VALUES_EQUAL(events[0].GetOwner(), "owner@builtin");
        UNIT_ASSERT_VALUES_EQUAL(events[0].GetACL(), "acl");
        UNIT_ASSERT(!events[0].GetResourcePoolUpserted().GetDescription().HasPathId());
    }

    Y_UNIT_TEST(ShouldRequestVersionNotOlderThanEventWhenResourcePoolIsAltered) {
        // given
        SchemeCache->Results.Push(MakePoolEntry("2"));

        // when
        const auto response = Dispatch(MakeTxEvent(7, NSchemeShard::TxAlterResourcePool));

        // then
        UNIT_ASSERT(std::holds_alternative<TOk>(response));
        UNIT_ASSERT_VALUES_EQUAL(SchemeCache->Calls.size(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(SchemeCache->Calls[0].PathId, PoolPathId);
        UNIT_ASSERT_VALUES_EQUAL(SchemeCache->Calls[0].MinVersion, 4u);
        const auto events = EventsBuffer->ExtractEvents();
        UNIT_ASSERT_VALUES_EQUAL(events.size(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(GetQueryLimit(events[0]), "2");
    }

    Y_UNIT_TEST(ShouldRegisterDroppedWithoutReadingWhenResourcePoolIsDropped) {
        // given
        const auto txEvent = MakeTxEvent(7, NSchemeShard::TxDropResourcePool);

        // when
        const auto response = Dispatch(txEvent);

        // then
        UNIT_ASSERT(std::holds_alternative<TOk>(response));
        const auto events = EventsBuffer->ExtractEvents();
        UNIT_ASSERT_VALUES_EQUAL(events.size(), 1u);
        UNIT_ASSERT(events[0].HasResourcePoolDropped());
        UNIT_ASSERT(SchemeCache->Calls.empty());
    }

    Y_UNIT_TEST(ShouldRegisterNothingWhenResourcePoolIsAlreadyDropped) {
        // given
        SchemeCache->Results.Push(std::optional<ISchemeCacheClient::TPathEntry>());
        SchemeShard->FindPathResults.Push(false);

        // when
        const auto response = Dispatch(MakeTxEvent(7, NSchemeShard::TxAlterResourcePool));

        // then
        UNIT_ASSERT(std::holds_alternative<TOk>(response));
        UNIT_ASSERT(EventsBuffer->ExtractEvents().empty());
        UNIT_ASSERT_VALUES_EQUAL(SchemeShard->FoundPathIds.size(), 1u);
        UNIT_ASSERT_VALUES_EQUAL(SchemeShard->FoundPathIds[0], PoolPathId);
    }

    Y_UNIT_TEST(ShouldRetryWhenSchemeCacheHasNotSeenExistingResourcePool) {
        // given
        SchemeCache->Results.Push(std::optional<ISchemeCacheClient::TPathEntry>());
        SchemeShard->FindPathResults.Push(true);
        SchemeCache->Results.Push(MakePoolEntry("5"));

        // when
        const auto response = Dispatch(MakeTxEvent(7, NSchemeShard::TxCreateResourcePool));

        // then
        UNIT_ASSERT(std::holds_alternative<TOk>(response));
        UNIT_ASSERT_VALUES_EQUAL(SchemeCache->Calls.size(), 2u);
        UNIT_ASSERT_VALUES_EQUAL(EventsBuffer->ExtractEvents().size(), 1u);
    }

    Y_UNIT_TEST(ShouldReturnBadRequestWhenPathIsNotResourcePool) {
        // given
        auto entry = MakePoolEntry("5");
        entry.ResourcePoolInfo = nullptr;
        TControlBoard::SetValue(1, Icb->ReplicationControls.SchemeEvents.HandlerAttempts);
        SchemeCache->Results.Push(entry);

        // when
        const auto response = Dispatch(MakeTxEvent(7, NSchemeShard::TxAlterResourcePool));

        // then
        UNIT_ASSERT(std::holds_alternative<TError>(response));
        UNIT_ASSERT_VALUES_EQUAL(
            static_cast<int>(std::get<TError>(response).Code),
            static_cast<int>(Ydb::StatusIds::BAD_REQUEST));
        UNIT_ASSERT(EventsBuffer->ExtractEvents().empty());
    }

    Y_UNIT_TEST(ShouldRegisterNothingWhenPartitionIsSplit) {
        // given
        const auto txEvent = MakeTxEvent(7, NSchemeShard::TxSplitTablePartition);

        // when
        const auto response = Dispatch(txEvent);

        // then
        UNIT_ASSERT(std::holds_alternative<TOk>(response));
        UNIT_ASSERT(EventsBuffer->ExtractEvents().empty());
    }

    Y_UNIT_TEST(ShouldReturnUnsupportedWhenOperationTypeIsUnknown) {
        // given
        const auto txEvent = MakeTxEvent(7, 100500);

        // when
        const auto response = Dispatch(txEvent);

        // then
        UNIT_ASSERT(std::holds_alternative<TError>(response));
        UNIT_ASSERT_VALUES_EQUAL(
            static_cast<int>(std::get<TError>(response).Code),
            static_cast<int>(Ydb::StatusIds::UNSUPPORTED));
    }

    Y_UNIT_TEST(ShouldStopAfterConfiguredAttemptsWhenSchemeCacheFails) {
        // given
        TControlBoard::SetValue(2, Icb->ReplicationControls.SchemeEvents.HandlerAttempts);
        for (int failure = 0; failure < 3; ++failure) {
            SchemeCache->Results.Push(MakeUnavailable());
        }

        // when
        const auto response = Dispatch(MakeTxEvent(7, NSchemeShard::TxAlterResourcePool));

        // then
        UNIT_ASSERT(std::holds_alternative<TError>(response));
        UNIT_ASSERT_VALUES_EQUAL(SchemeCache->Calls.size(), 2u);
    }

    Y_UNIT_TEST(ShouldRetryWhenInitialDelayExceedsMaxDelay) {
        // given
        TControlBoard::SetValue(5000, Icb->ReplicationControls.SchemeEvents.RetryInitialDelayMs);
        TControlBoard::SetValue(1, Icb->ReplicationControls.SchemeEvents.RetryMaxDelayMs);
        SchemeCache->Results.Push(MakeUnavailable());
        SchemeCache->Results.Push(MakePoolEntry("2"));

        // when
        const auto response = Dispatch(MakeTxEvent(7, NSchemeShard::TxAlterResourcePool));

        // then
        UNIT_ASSERT(std::holds_alternative<TOk>(response));
        UNIT_ASSERT_VALUES_EQUAL(SchemeCache->Calls.size(), 2u);
    }

    Y_UNIT_TEST(ShouldReturnTimeoutWhenSchemeCacheDoesNotAnswer) {
        // given
        TControlBoard::SetValue(1, Icb->ReplicationControls.SchemeEvents.HandlerAttempts);
        TControlBoard::SetValue(500, Icb->ReplicationControls.SchemeEvents.HandlerTimeoutMs);

        // when
        const auto response = Dispatch(MakeTxEvent(7, NSchemeShard::TxAlterResourcePool));

        // then
        UNIT_ASSERT(std::holds_alternative<TTimeout>(response));
        UNIT_ASSERT(EventsBuffer->ExtractEvents().empty());
    }
}

}
