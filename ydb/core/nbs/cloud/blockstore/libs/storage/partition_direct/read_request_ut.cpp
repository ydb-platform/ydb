#include "base_test_fixture.h"
#include "read_request_executor.h"
#include "read_request_multiple_location.h"
#include "read_request_single_location.h"

#include <library/cpp/testing/unittest/registar.h>

using namespace NKikimr;
using namespace NThreading;

namespace NYdb::NBS::NBlockStore::NStorage::NPartitionDirect {

////////////////////////////////////////////////////////////////////////////////

namespace {

IReadRequestExecutorPtr MakeReadExecutor(
    TBaseFixture& fixture,
    TReadHint readHint,
    EReadCompletion completion = EReadCompletion::FailFast,
    TString* buffer = nullptr)
{
    auto request = std::make_shared<TReadBlocksLocalRequest>(TRequestHeaders{
        .VolumeConfig = fixture.PartitionDirectService->GetVolumeConfig(),
        .RequestId = 1,
        .Range = ConvertRangeSafe<TBlockRange64>(fixture.ExpectedRange)});
    if (buffer) {
        request->Sglist = TGuardedSgList(
            TSgList{TBlockDataRef{buffer->data(), buffer->size()}});
    }
    return CreateReadRequestExecutor(
        fixture.Runtime->GetActorSystem(0),
        fixture.LogTitle,
        fixture.VChunkConfig,
        fixture.DirectBlockGroup,
        std::move(readHint),
        MakeIntrusive<TCallContext>(ui64{0}),
        std::move(request),
        NWilson::TTraceId(),
        completion);
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE(TReadRequestTest)
{
    Y_UNIT_TEST_F(ShouldCreateSingleLocationExecutor, TBaseFixture)
    {
        Init();

        ExpectedRange = TBlockRange16::WithLength(10, 1000);

        const auto readRequest =
            MakeReadExecutor(*this, DirtyMap->MakeReadHint(ExpectedRange));

        UNIT_ASSERT(
            std::dynamic_pointer_cast<TReadSingleLocationRequestExecutor>(
                readRequest) != nullptr);
        UNIT_ASSERT(
            std::dynamic_pointer_cast<TReadMultipleLocationRequestExecutor>(
                readRequest) == nullptr);

        auto future = readRequest->GetFuture();
        readRequest->Run();
        SetReadResult({.Error = MakeError(S_OK)}, false);
    }

    Y_UNIT_TEST_F(ShouldCreateMultipleLocationExecutor, TBaseFixture)
    {
        Init();

        ExpectedRange = TBlockRange16::WithLength(10, 1000);

        DirtyMap->RegisterInflightWrite(
            MakeKey(100),
            TBlockRange16::WithLength(20, 10));
        DirtyMap->WriteFinished(
            MakeKey(100),
            TBlockRange16::WithLength(20, 10),
            MakeAnsweredHosts(
                VChunkConfig.GetDesiredPBuffers(),
                VChunkConfig.GetDesiredPBuffers()));
        const auto readRequest =
            MakeReadExecutor(*this, DirtyMap->MakeReadHint(ExpectedRange));

        UNIT_ASSERT(
            std::dynamic_pointer_cast<TReadMultipleLocationRequestExecutor>(
                readRequest) != nullptr);
        UNIT_ASSERT(
            std::dynamic_pointer_cast<TReadSingleLocationRequestExecutor>(
                readRequest) == nullptr);

        auto future = readRequest->GetFuture();
        readRequest->Run();
        SetReadResult({.Error = MakeError(S_OK)}, false);
    }

    Y_UNIT_TEST_F(ShouldRead, TBaseFixture)
    {
        Init();

        ExpectedRange = TBlockRange16::WithLength(10, 10);

        const auto readRequest =
            MakeReadExecutor(*this, DirtyMap->MakeReadHint(ExpectedRange));
        auto future = readRequest->GetFuture();
        readRequest->Run();
        UNIT_ASSERT_VALUES_EQUAL(false, future.HasValue());

        SetReadResult({.Error = MakeError(S_OK)}, false);
        UNIT_ASSERT_VALUES_EQUAL(true, future.HasValue());
        const auto& response = future.GetValue();
        UNIT_ASSERT_VALUES_EQUAL(S_OK, response.Error.GetCode());
    }

    Y_UNIT_TEST_F(ShouldReadMultipleLocations, TBaseFixture)
    {
        Init();

        DirtyMap->RegisterInflightWrite(
            MakeKey(100),
            TBlockRange16::WithLength(20, 10));
        DirtyMap->WriteFinished(
            MakeKey(100),
            TBlockRange16::WithLength(20, 10),
            MakeAnsweredHosts(
                VChunkConfig.GetDesiredPBuffers(),
                VChunkConfig.GetDesiredPBuffers()));

        DirtyMap->RegisterInflightWrite(
            MakeKey(200),
            TBlockRange16::WithLength(40, 10));
        DirtyMap->WriteFinished(
            MakeKey(200),
            TBlockRange16::WithLength(40, 10),
            MakeAnsweredHosts(
                VChunkConfig.GetDesiredPBuffers(),
                VChunkConfig.GetDesiredPBuffers()));

        ExpectedRange = TBlockRange16::WithLength(10, 100);
        RangeData = GenerateRandomString(ExpectedRange.Size() * BlockSize);

        auto readHint = DirtyMap->MakeReadHint(ExpectedRange);
        UNIT_ASSERT_VALUES_EQUAL(5, readHint.RangeHints.size());

        TString readBuffer(RangeData.size(), '\0');
        const auto readRequest = MakeReadExecutor(
            *this,
            std::move(readHint),
            EReadCompletion::FailFast,
            &readBuffer);
        auto future = readRequest->GetFuture();
        readRequest->Run();
        UNIT_ASSERT_VALUES_EQUAL(false, future.HasValue());

        SetReadResult({.Error = MakeError(S_OK)}, false);
        UNIT_ASSERT_VALUES_EQUAL(true, future.HasValue());
        const auto& response = future.GetValue();
        UNIT_ASSERT_VALUES_EQUAL(S_OK, response.Error.GetCode());

        UNIT_ASSERT_VALUES_EQUAL(RangeData, readBuffer);
    }

    Y_UNIT_TEST_F(ShouldReportSplitReadErrorAccordingToPolicy, TBaseFixture)
    {
        Init();
        ExpectedRange = TBlockRange16::WithLength(0, 2);
        RangeData = GenerateRandomString(ExpectedRange.Size() * BlockSize);
        const auto dirty = TBlockRange16::WithLength(1, 1);
        const auto hosts = VChunkConfig.GetDesiredPBuffers();
        DirtyMap->RegisterInflightWrite(MakeKey(100), dirty);
        DirtyMap->WriteFinished(
            MakeKey(100),
            dirty,
            MakeAnsweredHosts(hosts, hosts));
        DirectBlockGroup->ReadBlocksFromPBufferHandler = [](const auto&...)
        {
            return MakeFuture(TDBGReadBlocksResponse{.Error = MakeError(E_IO)});
        };

        for (const auto completion:
             {EReadCompletion::FailFast, EReadCompletion::WaitAll})
        {
            TString buffer(RangeData.size(), '\0');
            const auto read = MakeReadExecutor(
                *this,
                DirtyMap->MakeReadHint(ExpectedRange),
                completion,
                &buffer);

            auto result = read->GetFuture();
            read->Run();
            UNIT_ASSERT_VALUES_EQUAL(1u, ReadPromises.size());
            UNIT_ASSERT_VALUES_EQUAL(
                completion == EReadCompletion::FailFast,
                result.IsReady());

            if (completion == EReadCompletion::FailFast) {
                const auto& released = result.GetValue().RangeLocksReleased;
                UNIT_ASSERT(released.Initialized());
                UNIT_ASSERT(!released.IsReady());
            }

            // A late successful DDisk read must not hide the PBuffer failure.
            SetReadResult({}, false);
            UNIT_ASSERT(result.IsReady());
            const auto& response = result.GetValue();
            UNIT_ASSERT_VALUES_EQUAL(E_REJECTED, response.Error.GetCode());
            if (completion == EReadCompletion::FailFast) {
                UNIT_ASSERT(response.RangeLocksReleased.HasValue());
            } else {
                UNIT_ASSERT(!response.RangeLocksReleased.Initialized());
            }
        }
    }

    Y_UNIT_TEST_F(ShouldHedgeReading, TBaseFixture)
    {
        Init();

        DirectBlockGroup->Oracle.ReadHedgingDelay = TDuration::Seconds(1);
        DirectBlockGroup->Oracle.ReadRequestTimeout = TDuration::Seconds(10);

        ExpectedRange = TBlockRange16::WithLength(10, 10);

        const auto readRequest =
            MakeReadExecutor(*this, DirtyMap->MakeReadHint(ExpectedRange));
        auto future = readRequest->GetFuture();
        readRequest->Run();
        UNIT_ASSERT_VALUES_EQUAL(false, future.HasValue());
        UNIT_ASSERT_VALUES_EQUAL(1, ReadPromises.size());

        UNIT_ASSERT_VALUES_EQUAL(2, ScheduledTasks.size());
        UNIT_ASSERT_VALUES_EQUAL(
            TDuration::Seconds(10),
            ScheduledTasks[0].Delay);
        UNIT_ASSERT_VALUES_EQUAL(
            TDuration::Seconds(1),
            ScheduledTasks[1].Delay);

        // Run hedging task
        ExpectedHost = 1;
        ScheduledTasks[1].Callback();
        UNIT_ASSERT_VALUES_EQUAL(2, ReadPromises.size());

        // Response with error for first request. This will trigger another
        // request to the third host.
        ExpectedHost = 2;
        ReadPromises[0].SetValue({.Error = MakeError(E_FAIL)});
        UNIT_ASSERT_VALUES_EQUAL(3, ReadPromises.size());
        UNIT_ASSERT_VALUES_EQUAL(false, future.HasValue());

        // Response with error for third request. This will not trigger another
        // request.
        ReadPromises[2].SetValue({.Error = MakeError(E_FAIL)});
        UNIT_ASSERT_VALUES_EQUAL(3, ReadPromises.size());
        UNIT_ASSERT_VALUES_EQUAL(false, future.HasValue());

        // Response with success for second request.
        ReadPromises[1].SetValue({.Error = MakeError(S_OK)});
        UNIT_ASSERT_VALUES_EQUAL(true, future.HasValue());
        const auto& response = future.GetValue();
        UNIT_ASSERT_VALUES_EQUAL(S_OK, response.Error.GetCode());
    }

    Y_UNIT_TEST_F(ShouldHedgeAllReadAttempts, TBaseFixture)
    {
        Init();

        DirectBlockGroup->Oracle.ReadHedgingDelay = TDuration::Seconds(1);
        DirectBlockGroup->Oracle.ReadRequestTimeout = TDuration::Seconds(10);

        ExpectedRange = TBlockRange16::WithLength(10, 10);

        const auto readRequest =
            MakeReadExecutor(*this, DirtyMap->MakeReadHint(ExpectedRange));
        auto future = readRequest->GetFuture();
        readRequest->Run();
        UNIT_ASSERT_VALUES_EQUAL(false, future.HasValue());
        UNIT_ASSERT_VALUES_EQUAL(1, ReadPromises.size());

        UNIT_ASSERT_VALUES_EQUAL(2, ScheduledTasks.size());
        UNIT_ASSERT_VALUES_EQUAL(
            TDuration::Seconds(10),
            ScheduledTasks[0].Delay);
        UNIT_ASSERT_VALUES_EQUAL(
            TDuration::Seconds(1),
            ScheduledTasks[1].Delay);

        // Run hedging task #1. Will launch a new read request from H1.
        ExpectedHost = 1;
        ScheduledTasks[1].Callback();
        UNIT_ASSERT_VALUES_EQUAL(3, ScheduledTasks.size());
        UNIT_ASSERT_VALUES_EQUAL(2, ReadPromises.size());

        // Run hedging task #2. Will launch a new read request from H2.
        ExpectedHost = 2;
        ScheduledTasks[2].Callback();
        UNIT_ASSERT_VALUES_EQUAL(4, ScheduledTasks.size());
        UNIT_ASSERT_VALUES_EQUAL(3, ReadPromises.size());

        // Run hedging task #3. Will not launch a new read request.
        ExpectedHost = 3;
        ScheduledTasks[3].Callback();
        UNIT_ASSERT_VALUES_EQUAL(4, ScheduledTasks.size());
        UNIT_ASSERT_VALUES_EQUAL(3, ReadPromises.size());

        // Response with error for first request.
        ReadPromises[0].SetValue({.Error = MakeError(E_FAIL)});
        UNIT_ASSERT_VALUES_EQUAL(3, ReadPromises.size());
        UNIT_ASSERT_VALUES_EQUAL(false, future.HasValue());

        // Response with error for second request.
        ReadPromises[1].SetValue({.Error = MakeError(E_FAIL)});
        UNIT_ASSERT_VALUES_EQUAL(3, ReadPromises.size());
        UNIT_ASSERT_VALUES_EQUAL(false, future.HasValue());

        // Response with success for third request.
        ReadPromises[2].SetValue({.Error = MakeError(S_OK)});
        UNIT_ASSERT_VALUES_EQUAL(true, future.HasValue());
        const auto& response = future.GetValue();
        UNIT_ASSERT_VALUES_EQUAL(S_OK, response.Error.GetCode());
    }
}

////////////////////////////////////////////////////////////////////////////////

}   // namespace NYdb::NBS::NBlockStore::NStorage::NPartitionDirect
