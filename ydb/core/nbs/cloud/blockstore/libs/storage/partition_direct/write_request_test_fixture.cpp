#include "write_request_test_fixture.h"

using namespace NThreading;

namespace NYdb::NBS::NBlockStore::NStorage::NPartitionDirect {

////////////////////////////////////////////////////////////////////////////////

void TWriteClientMock::OnWriteBlocksResponse(
    std::shared_ptr<TWriteRequestBundle> bundle,
    const TWriteRequestResponse& response)
{
    // Reply() closes the executor depender before this callback. The
    // caller's original Sglist is a different object and must stay open.
    UNIT_ASSERT(!bundle->GetSgList().Acquire());
    AllCompletedWrites = AllCompletedWrites.Union(response.Hosts.WithCopy);
    Response = response;
}

void TWriteClientMock::OnBelatedWriteBlocksResponse(
    std::shared_ptr<TWriteRequestBundle> bundle,
    TWriteHostsState hosts)
{
    Y_UNUSED(bundle);
    AllCompletedWrites = AllCompletedWrites.Union(hosts.WithCopy);
    BelatedConfirmed = BelatedConfirmed.Union(hosts.Confirmed);
    BelatedUncertain = BelatedUncertain.Union(hosts.Uncertain);
    BelatedFullyAnswered = BelatedFullyAnswered.Union(hosts.GetFullyAnswered());
}

////////////////////////////////////////////////////////////////////////////////

void TWriteRequestTestFixture::Init()
{
    TBaseFixture::Init();

    DirectBlockGroup->Oracle.WriteHedgingDelay = HedgeDelay;
    DirectBlockGroup->Oracle.WriteRequestTimeout = Timeout;

    ExpectedRange = Range;
    RangeData = GenerateRandomString(BlockSize * Range.Size());

    DirectBlockGroup->WriteBlocksToPBufferHandler = [this]   //
        (ui32 vChunkIndex,
         ui8 hostIndex,
         TPBufferKey pBufferKey,
         TBlockRange16 range,
         const TGuardedSgList& guardedSglist,
         const TBlockChecksums& checksums,
         const NWilson::TTraceId& traceId)
    {
        Y_UNUSED(hostIndex, pBufferKey, traceId, guardedSglist, checksums);

        UNIT_ASSERT_VALUES_EQUAL(VChunkConfig.GetVChunkIndex(), vChunkIndex);
        UNIT_ASSERT_VALUES_EQUAL(ExpectedRange, range);

        TPromise<TDBGWriteBlocksResponse> response(
            NewPromise<TDBGWriteBlocksResponse>());
        DirectWritePromises.push_back(std::move(response));

        return DirectWritePromises.back().GetFuture();
    };

    DirectBlockGroup->WriteBlocksToManyPBuffersHandler =
        [this](
            ui32 vChunkIndex,
            THostIndex coordinatorHostIndex,
            THostMask hostIndexes,
            TPBufferKey pBufferKey,
            TBlockRange16 range,
            TDuration replyTimeout,
            const TGuardedSgList& guardedSglist,
            const TBlockChecksums& checksums,
            const NWilson::TTraceId& traceId,
            IDirectBlockGroup::TWriteBlocksToManyPBuffersCallback callback)
    {
        Y_UNUSED(
            vChunkIndex,
            coordinatorHostIndex,
            hostIndexes,
            pBufferKey,
            range,
            replyTimeout,
            guardedSglist,
            checksums,
            traceId);

        // Store the callback so tests can invoke it later to simulate a
        // response (possibly multiple times).
        ManyPBufferCallback = std::move(callback);
    };

    DirectBlockGroup->ScheduleHandler = [&](TDuration delay, TCallback callback)
    {
        Scheduled.emplace_back(delay, std::move(callback));
    };
}

// static
TDBGWriteBlocksResponse TWriteRequestTestFixture::CreateOkDirectResponse()
{
    return {.Error = MakeError(S_OK)};
}

// static
TDBGWriteBlocksResponse TWriteRequestTestFixture::CreateFailDirectResponse()
{
    return {.Error = MakeError(E_FAIL, "direct write failed")};
}

// static
TDBGWriteBlocksToManyPBuffersResponse
TWriteRequestTestFixture::CreateOkResponse()
{
    TDBGWriteBlocksToManyPBuffersResponse okResponse;
    okResponse.Responses.push_back(
        {.HostIndex = THostIndex{0}, .Error = MakeError(S_OK)});
    okResponse.Responses.push_back(
        {.HostIndex = THostIndex{1}, .Error = MakeError(S_OK)});
    okResponse.Responses.push_back(
        {.HostIndex = THostIndex{2}, .Error = MakeError(S_OK)});

    return okResponse;
}

// static
TDBGWriteBlocksToManyPBuffersResponse
TWriteRequestTestFixture::CreateOneOkResponse(THostIndex hostIndex)
{
    TDBGWriteBlocksToManyPBuffersResponse partiallyOkResponse;
    partiallyOkResponse.Responses.push_back(
        {.HostIndex = hostIndex, .Error = MakeError(S_OK)});

    return partiallyOkResponse;
}

// static
TDBGWriteBlocksToManyPBuffersResponse
TWriteRequestTestFixture::CreateDBGErrorResponse()
{
    TDBGWriteBlocksToManyPBuffersResponse dbgErrorResponse;
    return dbgErrorResponse;
}

TDirectBlockGroupMock::TWriteBlocksToManyPBuffersHandler
TWriteRequestTestFixture::GetManyPBuffersHandlerWithImmediateOkResponse()
{
    auto result =
        [this](
            ui32 vChunkIndex,
            THostIndex coordinatorHostIndex,
            THostMask hostIndexes,
            TPBufferKey pBufferKey,
            TBlockRange16 range,
            TDuration replyTimeout,
            const TGuardedSgList& guardedSglist,
            const TBlockChecksums& checksums,
            const NWilson::TTraceId& traceId,
            IDirectBlockGroup::TWriteBlocksToManyPBuffersCallback callback)
    {
        Y_UNUSED(
            coordinatorHostIndex,
            replyTimeout,
            guardedSglist,
            checksums,
            traceId);

        UNIT_ASSERT_VALUES_EQUAL(UserPBufferKey.Print(), pBufferKey.Print());
        UNIT_ASSERT_VALUES_EQUAL(VChunkConfig.GetVChunkIndex(), vChunkIndex);
        UNIT_ASSERT_VALUES_EQUAL(ExpectedRange, range);

        UNIT_ASSERT_VALUES_EQUAL(3u, hostIndexes.Count());

        UNIT_ASSERT_EQUAL(
            true,
            VChunkConfig.GetDesiredPBuffers().Get(hostIndexes.Get(0)));
        UNIT_ASSERT_EQUAL(
            true,
            VChunkConfig.GetDesiredPBuffers().Get(hostIndexes.Get(1)));
        UNIT_ASSERT_EQUAL(
            true,
            VChunkConfig.GetDesiredPBuffers().Get(hostIndexes.Get(2)));

        callback(CreateOkResponse());
    };

    return result;
}

TWriteRequestExecutorPtr TWriteRequestTestFixture::CreateRequestExecutor(
    TRequestHeaders headers,
    EWriteMode writeMode,
    const TBlockChecksums& checksums)
{
    auto originalRequest =
        std::make_shared<TWriteBlocksLocalRequest>(std::move(headers));
    originalRequest->Sglist = MakeSgList();
    originalRequest->Checksums = checksums;
    LastRequest = originalRequest;

    auto bundle = std::make_shared<TWriteRequestBundle>(
        Runtime->GetActorSystem(0),
        WriteClient,
        std::move(originalRequest),
        NWilson::TTraceId(),
        MakeIntrusive<TCallContext>(),
        Range);
    bundle->SetPBufferKey(UserPBufferKey);

    WriteClient->Response.reset();
    DirectBlockGroup->Oracle.WriteMode = writeMode;

    auto request = CreateWriteRequestExecutor(
        Runtime->GetActorSystem(0),
        LogTitle,
        VChunkConfig,
        DirectBlockGroup,
        std::move(bundle));

    return request;
}

void TWriteRequestTestFixture::RunScheduledHedge()
{
    UNIT_ASSERT_VALUES_EQUAL(2, Scheduled.size());
    UNIT_ASSERT_VALUES_EQUAL(Timeout, Scheduled[0].first);
    UNIT_ASSERT_VALUES_EQUAL(HedgeDelay, Scheduled[1].first);

    Scheduled[1].second();
}

////////////////////////////////////////////////////////////////////////////////

}   // namespace NYdb::NBS::NBlockStore::NStorage::NPartitionDirect
