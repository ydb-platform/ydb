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

    Y_UNIT_TEST_F(
        ShouldFailFlushWhenOwnerIsReleasedDuringCooldown,
        TBaseFixture)
    {
        Init();
        DirectBlockGroup->Oracle.FlushRequestCooldown = TDuration::Minutes(1);
        const THostRoute route{.SourceHostIndex = 1, .DestinationHostIndex = 2};
        TFlushHint hint;
        hint.Segments.push_back(TPBufferSegment{
            .PBufferKey = MakeKey(42),
            .Range = TBlockRange16::WithLength(10, 3)});
        auto flush = std::make_shared<TFlushRequestExecutor>(
            Runtime->GetActorSystem(0),
            LogTitle,
            VChunkConfig,
            DirectBlockGroup,
            route,
            std::move(hint),
            NWilson::TSpan());
        auto reply = flush->GetFuture();
        flush->Run();
        UNIT_ASSERT(!reply.IsReady());
        UNIT_ASSERT_VALUES_EQUAL(1u, ScheduledTasks.size());

        flush.reset();
        UNIT_ASSERT(reply.HasValue());
        const auto& result = reply.GetValue();
        UNIT_ASSERT(result.FlushOk.empty());
        UNIT_ASSERT_VALUES_EQUAL(1u, result.FlushFailed.size());
        UNIT_ASSERT_VALUES_EQUAL(
            MakeKey(42).Print(),
            result.FlushFailed.front().Print());

        ScheduledTasks.front().Callback();
        UNIT_ASSERT(FlushPromises.empty());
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

        // A flush already sent must report its actual transport result.
        flushRequest->CancelCooldown();
        UNIT_ASSERT(!future.IsReady());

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
