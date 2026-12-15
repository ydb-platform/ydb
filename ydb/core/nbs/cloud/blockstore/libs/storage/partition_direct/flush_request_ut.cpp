#include "flush_request.h"

#include "base_test_fixture.h"

#include <library/cpp/testing/unittest/registar.h>

using namespace NKikimr;
using namespace NThreading;

namespace NYdb::NBS::NBlockStore::NStorage::NPartitionDirect {

////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE(TFlushRequestTest)
{
    Y_UNIT_TEST_F(AllOK, TBaseFixture)
    {
        Init();

        THostRoute route{.SourceHostIndex = 0, .DestinationHostIndex = 0};
        TFlushHint hint;
        hint.Segments.push_back(TPBufferSegment{
            .PBufferKey = MakeKey(42),
            .Range = TBlockRange16::WithLength(10, 3)});
        hint.Segments.push_back(TPBufferSegment{
            .PBufferKey = MakeKey(43),
            .Range = TBlockRange16::WithLength(20, 3)});

        auto flushRequest = std::make_shared<TFlushRequestExecutor>(
            Runtime->GetActorSystem(0),
            LogTitle,
            VChunkConfig,
            DirectBlockGroup,
            route,
            std::move(hint),
            NWilson::TSpan());

        auto future = flushRequest->GetFuture();
        flushRequest->Run();

        UNIT_ASSERT_VALUES_EQUAL(false, future.HasValue());

        UNIT_ASSERT_VALUES_EQUAL(1, FlushPromises.size());
        SetFlushResult(
            TDBGFlushResponse{.Errors{MakeError(S_OK), MakeError(S_OK)}},
            false);

        UNIT_ASSERT_VALUES_EQUAL(true, future.HasValue());
        const auto& response = future.GetValue();
        UNIT_ASSERT_VALUES_EQUAL(2, response.FlushOk.size());
        UNIT_ASSERT_VALUES_EQUAL(
            MakeKey(42).Print(),
            response.FlushOk[0].Print());
        UNIT_ASSERT_VALUES_EQUAL(
            MakeKey(43).Print(),
            response.FlushOk[1].Print());
        UNIT_ASSERT_VALUES_EQUAL(0, response.FlushFailed.size());
        UNIT_ASSERT_EQUAL_C(route, response.Route, response.Route.DebugPrint());
    }

    Y_UNIT_TEST_F(PartialOK, TBaseFixture)
    {
        Init();

        THostRoute route{.SourceHostIndex = 1, .DestinationHostIndex = 2};
        TFlushHint hint;
        hint.Segments.push_back(TPBufferSegment{
            .PBufferKey = MakeKey(42),
            .Range = TBlockRange16::WithLength(10, 3)});
        hint.Segments.push_back(TPBufferSegment{
            .PBufferKey = MakeKey(43),
            .Range = TBlockRange16::WithLength(20, 3)});

        auto flushRequest = std::make_shared<TFlushRequestExecutor>(
            Runtime->GetActorSystem(0),
            LogTitle,
            VChunkConfig,
            DirectBlockGroup,
            route,
            std::move(hint),
            NWilson::TSpan());

        auto future = flushRequest->GetFuture();
        flushRequest->Run();

        UNIT_ASSERT_VALUES_EQUAL(false, future.HasValue());

        UNIT_ASSERT_VALUES_EQUAL(1, FlushPromises.size());
        SetFlushResult(
            TDBGFlushResponse{.Errors{MakeError(S_OK), MakeError(E_FAIL)}},
            false);

        UNIT_ASSERT_VALUES_EQUAL(true, future.HasValue());
        const auto& response = future.GetValue();
        UNIT_ASSERT_VALUES_EQUAL(1, response.FlushOk.size());
        UNIT_ASSERT_VALUES_EQUAL(
            MakeKey(42).Print(),
            response.FlushOk[0].Print());
        UNIT_ASSERT_VALUES_EQUAL(1, response.FlushFailed.size());
        UNIT_ASSERT_VALUES_EQUAL(
            MakeKey(43).Print(),
            response.FlushFailed[0].Print());
        UNIT_ASSERT_EQUAL_C(route, response.Route, response.Route.DebugPrint());
    }

    Y_UNIT_TEST_F(AllFailed, TBaseFixture)
    {
        Init();

        THostRoute route{.SourceHostIndex = 1, .DestinationHostIndex = 2};
        TFlushHint hint;
        hint.Segments.push_back(TPBufferSegment{
            .PBufferKey = MakeKey(42),
            .Range = TBlockRange16::WithLength(10, 3)});
        hint.Segments.push_back(TPBufferSegment{
            .PBufferKey = MakeKey(43),
            .Range = TBlockRange16::WithLength(20, 3)});

        auto flushRequest = std::make_shared<TFlushRequestExecutor>(
            Runtime->GetActorSystem(0),
            LogTitle,
            VChunkConfig,
            DirectBlockGroup,
            route,
            std::move(hint),
            NWilson::TSpan());

        auto future = flushRequest->GetFuture();
        flushRequest->Run();

        UNIT_ASSERT_VALUES_EQUAL(false, future.HasValue());

        UNIT_ASSERT_VALUES_EQUAL(1, FlushPromises.size());
        SetFlushResult(
            TDBGFlushResponse{.Errors{MakeError(E_FAIL), MakeError(E_FAIL)}},
            false);

        UNIT_ASSERT_VALUES_EQUAL(true, future.HasValue());
        const auto& response = future.GetValue();
        UNIT_ASSERT_VALUES_EQUAL(0, response.FlushOk.size());
        UNIT_ASSERT_VALUES_EQUAL(2, response.FlushFailed.size());
        UNIT_ASSERT_VALUES_EQUAL(
            MakeKey(42).Print(),
            response.FlushFailed[0].Print());
        UNIT_ASSERT_VALUES_EQUAL(
            MakeKey(43).Print(),
            response.FlushFailed[1].Print());
        UNIT_ASSERT_EQUAL_C(route, response.Route, response.Route.DebugPrint());
    }

    Y_UNIT_TEST_F(FailOnTimeout, TBaseFixture)
    {
        Init();
        DirectBlockGroup->Oracle.FlushRequestTimeout = TDuration::Seconds(5);

        THostRoute route{.SourceHostIndex = 1, .DestinationHostIndex = 2};
        TFlushHint hint;
        hint.Segments.push_back(TPBufferSegment{
            .PBufferKey = MakeKey(42),
            .Range = TBlockRange16::WithLength(10, 3)});
        hint.Segments.push_back(TPBufferSegment{
            .PBufferKey = MakeKey(43),
            .Range = TBlockRange16::WithLength(20, 3)});

        auto flushRequest = std::make_shared<TFlushRequestExecutor>(
            Runtime->GetActorSystem(0),
            LogTitle,
            VChunkConfig,
            DirectBlockGroup,
            route,
            std::move(hint),
            NWilson::TSpan());

        auto future = flushRequest->GetFuture();
        flushRequest->Run();

        UNIT_ASSERT_VALUES_EQUAL(false, future.HasValue());

        UNIT_ASSERT_VALUES_EQUAL(1, FlushPromises.size());
        UNIT_ASSERT_VALUES_EQUAL(1, ScheduledTasks.size());
        UNIT_ASSERT_VALUES_EQUAL(
            DirectBlockGroup->Oracle.FlushRequestTimeout,
            ScheduledTasks[0].Delay);
        // Timeout.
        ScheduledTasks[0].Callback();

        UNIT_ASSERT_VALUES_EQUAL(true, future.HasValue());
        const auto& response = future.GetValue();
        UNIT_ASSERT_VALUES_EQUAL(0, response.FlushOk.size());
        UNIT_ASSERT_VALUES_EQUAL(2, response.FlushFailed.size());
        UNIT_ASSERT_VALUES_EQUAL(
            MakeKey(42).Print(),
            response.FlushFailed[0].Print());
        UNIT_ASSERT_VALUES_EQUAL(
            MakeKey(43).Print(),
            response.FlushFailed[1].Print());
        UNIT_ASSERT_EQUAL_C(route, response.Route, response.Route.DebugPrint());
    }

    // The timeout reply does not retire the transport request: the DDisk may
    // still apply the Sync, so the transport future waits for its result.
    Y_UNIT_TEST_F(TransportFutureWaitsForLateResponseAfterTimeout, TBaseFixture)
    {
        Init();
        DirectBlockGroup->Oracle.FlushRequestTimeout = TDuration::Seconds(5);

        THostRoute route{.SourceHostIndex = 1, .DestinationHostIndex = 2};
        TFlushHint hint;
        hint.Segments.push_back(TPBufferSegment{
            .PBufferKey = MakeKey(42),
            .Range = TBlockRange16::WithLength(10, 3)});
        hint.Segments.push_back(TPBufferSegment{
            .PBufferKey = MakeKey(43),
            .Range = TBlockRange16::WithLength(20, 3)});

        auto flushRequest = std::make_shared<TFlushRequestExecutor>(
            Runtime->GetActorSystem(0),
            LogTitle,
            VChunkConfig,
            DirectBlockGroup,
            route,
            std::move(hint),
            NWilson::TSpan());

        auto future = flushRequest->GetFuture();
        auto transportFuture = flushRequest->GetTransportFuture();
        flushRequest->Run();

        UNIT_ASSERT_VALUES_EQUAL(1, FlushPromises.size());
        UNIT_ASSERT_VALUES_EQUAL(1, ScheduledTasks.size());
        // Timeout.
        ScheduledTasks[0].Callback();

        UNIT_ASSERT_VALUES_EQUAL(true, future.HasValue());
        UNIT_ASSERT_VALUES_EQUAL(2, future.GetValue().FlushFailed.size());
        UNIT_ASSERT_VALUES_EQUAL(false, transportFuture.HasValue());

        // The late transport response carries the real result.
        SetFlushResult(
            TDBGFlushResponse{.Errors{MakeError(S_OK), MakeError(E_FAIL)}},
            false);

        UNIT_ASSERT_VALUES_EQUAL(true, transportFuture.HasValue());
        const auto& response = transportFuture.GetValue();
        UNIT_ASSERT_VALUES_EQUAL(1, response.FlushOk.size());
        UNIT_ASSERT_VALUES_EQUAL(
            MakeKey(42).Print(),
            response.FlushOk[0].Print());
        UNIT_ASSERT_VALUES_EQUAL(1, response.FlushFailed.size());
        UNIT_ASSERT_VALUES_EQUAL(
            MakeKey(43).Print(),
            response.FlushFailed[0].Print());
        UNIT_ASSERT_EQUAL_C(route, response.Route, response.Route.DebugPrint());

        // The reply sent on timeout is not changed by the late response.
        UNIT_ASSERT_VALUES_EQUAL(0, future.GetValue().FlushOk.size());
        UNIT_ASSERT_VALUES_EQUAL(2, future.GetValue().FlushFailed.size());
    }

    Y_UNIT_TEST_F(CooldownDelaysFlushRequest, TBaseFixture)
    {
        Init();

        // When the oracle reports a non-zero cooldown, the flush request must
        // not be issued immediately. Instead it is scheduled after the
        // cooldown delay.
        const auto cooldown = TDuration::MilliSeconds(30);
        DirectBlockGroup->Oracle.FlushRequestCooldown = cooldown;
        DirectBlockGroup->Oracle.FlushRequestTimeout = TDuration::Seconds(5);

        THostRoute route{.SourceHostIndex = 1, .DestinationHostIndex = 2};
        TFlushHint hint;
        hint.Segments.push_back(TPBufferSegment{
            .PBufferKey = MakeKey(42),
            .Range = TBlockRange16::WithLength(10, 3)});

        auto flushRequest = std::make_shared<TFlushRequestExecutor>(
            Runtime->GetActorSystem(0),
            LogTitle,
            VChunkConfig,
            DirectBlockGroup,
            route,
            std::move(hint),
            NWilson::TSpan());

        auto future = flushRequest->GetFuture();
        flushRequest->Run();

        // No flush request is issued yet - only the cooldown was scheduled.
        UNIT_ASSERT_VALUES_EQUAL(false, future.HasValue());
        UNIT_ASSERT_VALUES_EQUAL(0, FlushPromises.size());
        UNIT_ASSERT_VALUES_EQUAL(1, ScheduledTasks.size());
        UNIT_ASSERT_VALUES_EQUAL(cooldown, ScheduledTasks[0].Delay);

        // Fire the cooldown timer - the actual flush request is now issued.
        ScheduledTasks[0].Callback();

        UNIT_ASSERT_VALUES_EQUAL(1, FlushPromises.size());
        // A request timeout is scheduled once the flush actually starts.
        UNIT_ASSERT_VALUES_EQUAL(2, ScheduledTasks.size());
        UNIT_ASSERT_VALUES_EQUAL(
            DirectBlockGroup->Oracle.FlushRequestTimeout,
            ScheduledTasks[1].Delay);

        SetFlushResult(TDBGFlushResponse{.Errors{MakeError(S_OK)}}, false);

        UNIT_ASSERT_VALUES_EQUAL(true, future.HasValue());
        const auto& response = future.GetValue();
        UNIT_ASSERT_VALUES_EQUAL(1, response.FlushOk.size());
        UNIT_ASSERT_VALUES_EQUAL(
            MakeKey(42).Print(),
            response.FlushOk[0].Print());
        UNIT_ASSERT_VALUES_EQUAL(0, response.FlushFailed.size());
        UNIT_ASSERT_EQUAL_C(route, response.Route, response.Route.DebugPrint());
    }
}

////////////////////////////////////////////////////////////////////////////////

}   // namespace NYdb::NBS::NBlockStore::NStorage::NPartitionDirect
