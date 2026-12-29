#include "vchunk.h"

#include "base_test_fixture.h"

#include <ydb/core/nbs/cloud/storage/core/libs/coroutine/executor_ut.h>

#include <library/cpp/testing/unittest/registar.h>

using namespace NKikimr;
using namespace NThreading;

namespace NYdb::NBS::NBlockStore::NStorage::NPartitionDirect {

////////////////////////////////////////////////////////////////////////////////

namespace {

// GetSafeBarrierForErase asserts it runs on the vchunk's executor thread, so
// hop onto the executor and bring the value back.
std::optional<ui64> GetSafeBarrierOnExecutor(
    const TExecutorPtr& executor,
    TVChunk& vchunk)
{
    auto promise = NThreading::NewPromise<std::optional<ui64>>();
    auto future = promise.GetFuture();
    executor->ExecuteSimple(
        [promise = std::move(promise), &vchunk]() mutable
        { promise.SetValue(vchunk.GetSafeBarrierForErase()); });
    return future.GetValue(TDuration::Seconds(10));
}

struct TCopyCommitFixture: TBaseFixture
{
    std::shared_ptr<TVChunk> VChunk;

    void StartLastCopyRange()
    {
        Init();

        // No spare host can take over when H0 goes offline.
        VChunkConfig.DisableHost(3);
        VChunkConfig.SetWatermark(0, DefaultVChunkSize - CopyRangeSize);
        DirectBlockGroup->ReadBlocksFromDDiskHandler = [&](const auto&...)
        {
            auto promise = NewPromise<TDBGReadBlocksResponse>();
            auto future = promise.GetFuture();
            auto guard = TGuard(PromisesGuard);
            ReadPromises.push_back(std::move(promise));
            return future;
        };
        DirectBlockGroup->WriteBlocksToDDiskHandler = [&](const auto&...)
        {
            auto promise = NewPromise<TDBGWriteBlocksResponse>();
            auto future = promise.GetFuture();
            auto guard = TGuard(PromisesGuard);
            WritePromises.push_back(std::move(promise));
            return future;
        };

        VChunk = std::make_shared<TVChunk>(
            Runtime->GetActorSystem(0),
            PartitionDirectService.get(),
            VChunkConfig,
            DirectBlockGroup,
            3,
            DefaultVChunkSize,
            Counters);
        VChunk->Start();
        DirectBlockGroup->GetExecutor()->ExecuteSimple(
            [this] { VChunk->SetHostState(4, EHostState::TemporaryOffline); });
        CommitConfig();

        UNIT_ASSERT(WaitReadRequests(1, TDuration::Seconds(10)));
        SetReadResult({.Error = MakeError(S_OK)}, true);
        UNIT_ASSERT(WaitWriteRequests(1, TDuration::Seconds(10)));
    }

    void
    FinishCopyWithPendingCommits(THostIndex host, EHostState state, ui32 code)
    {
        auto ready = NewPromise<void>();
        auto wait = ready.GetFuture();
        DirectBlockGroup->GetExecutor()->ExecuteSimple(
            [this, host, state, code, ready]() mutable
            {
                VChunk->SetHostState(host, state);
                VChunk->SetHostState(host, EHostState::Online);
                SetWriteResult({.Error = MakeError(code)}, false);
                // Skipping the completion must not stall later changes.
                VChunk->SetHostState(3, EHostState::Online);
                ready.SetValue();
            });
        wait.GetValue(TDuration::Seconds(10));

        CommitConfig();
        CommitConfig();
        CommitConfig();
        UNIT_ASSERT(ConfigCommits.empty());
        UNIT_ASSERT(!AccessConfig(*VChunk).GetDisabledHosts().Get(3));
    }

    void StopAndDrainCopyRead()
    {
        UNIT_ASSERT(WaitReadRequests(1, TDuration::Seconds(10)));
        VChunk->Stop().GetValue(TDuration::Seconds(10));

        // Stop drops the copier, but the mock still owns the read response.
        // Release the read executor and its range lock while VChunk is alive.
        auto drained = NewPromise<void>();
        auto wait = drained.GetFuture();
        DirectBlockGroup->GetExecutor()->ExecuteSimple(
            [this, drained]() mutable
            {
                SetReadResult({.Error = MakeError(S_OK)}, false);
                drained.SetValue();
            });
        wait.GetValue(TDuration::Seconds(10));
        UNIT_ASSERT(WritePromises.empty());
    }
};

}   // namespace

////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE(TVChunkTest)
{
    Y_UNIT_TEST_F(ShouldScheduleCleanup, TBaseFixture)
    {
        Init();

        const TBlockRange64 range = TBlockRange64::WithLength(10, 1);
        ExpectedRange = range;
        RangeData = GenerateRandomString(BlockSize * range.Size());

        auto callContext = MakeIntrusive<TCallContext>(static_cast<ui64>(0));
        auto request =
            std::make_shared<TWriteBlocksLocalRequest>(TRequestHeaders{
                .VolumeConfig = PartitionDirectService->GetVolumeConfig(),
                .RequestId = 1,
                .Range = range});
        request->Sglist = MakeSgList();

        auto vchunk = std::make_shared<TVChunk>(
            Runtime->GetActorSystem(0),
            PartitionDirectService.get(),
            VChunkConfig,
            DirectBlockGroup,
            3,   // syncRequestsBatchSize
            DefaultVChunkSize,
            Counters);
        vchunk->Start();

        // Run write request
        auto future =
            vchunk->WriteBlocksLocal(callContext, request, NWilson::TTraceId());

        // Wait for three PBuffers write requests.
        UNIT_ASSERT_VALUES_EQUAL(
            true,
            WaitWriteRequests(3, TDuration::Seconds(10)));

        // Finish write to PBuffers requests with success.
        SetWriteResult(TDBGWriteBlocksResponse{.Error = MakeError(S_OK)}, true);

        // Wait for write blocks response.
        const auto& result = future.GetValue(TDuration::Seconds(10));
        UNIT_ASSERT_VALUES_EQUAL_C(
            S_OK,
            result.Error.GetCode(),
            FormatError(result.Error));

        // Wait for VChunk scheduled cleaning up (flushes).
        UNIT_ASSERT_VALUES_EQUAL(
            true,
            WaitScheduledTasks(1, TDuration::Seconds(10)));

        // Should not run flushes
        UNIT_ASSERT_VALUES_EQUAL(
            false,
            WaitFlushRequests(3, TDuration::MilliSeconds(100)));

        // Run tasks with cleanup (flushes).
        RunScheduledTasks();

        // Wait for three PBuffers flush requests.
        UNIT_ASSERT_VALUES_EQUAL(
            true,
            WaitFlushRequests(3, TDuration::Seconds(10)));

        // Finish flush PBuffers requests with success.
        SetFlushResult(TDBGFlushResponse{.Errors{MakeError(S_OK)}}, true);

        // Wait for VChunk scheduled cleaning up (erase).
        UNIT_ASSERT_VALUES_EQUAL(
            true,
            WaitScheduledTasks(1, TDuration::Seconds(10)));

        // Run tasks with cleanup (erases).
        RunScheduledTasks();

        UNIT_ASSERT_VALUES_EQUAL(
            true,
            WaitEraseRequests(3, TDuration::Seconds(10)));

        // Finish erase requests with success.
        SetEraseResult(TDBGEraseResponse{.Error = MakeError(S_OK)}, true);

        // Should get scheduled tasks.
        UNIT_ASSERT_VALUES_EQUAL(
            true,
            WaitScheduledTasks(1, TDuration::MilliSeconds(100)));

        auto onStop = vchunk->Stop();
        onStop.GetValue(TDuration::Seconds(10));
    }

    Y_UNIT_TEST_F(ShouldHoldSafeBarrierForInflightWrite, TBaseFixture)
    {
        Init();

        const TBlockRange64 range = TBlockRange64::WithLength(10, 1);
        ExpectedRange = range;
        RangeData = GenerateRandomString(BlockSize * range.Size());

        // Force the next generated lsn to be 123 (LsnGenerator pre-increments).
        PartitionDirectService->LsnGenerator = 122;

        auto vchunk = std::make_shared<TVChunk>(
            Runtime->GetActorSystem(0),
            PartitionDirectService.get(),
            VChunkConfig,
            DirectBlockGroup,
            3,   // syncRequestsBatchSize
            DefaultVChunkSize,
            Counters);
        vchunk->Start();

        // No write yet -> no safe barrier.
        UNIT_ASSERT(
            !GetSafeBarrierOnExecutor(DirectBlockGroup->GetExecutor(), *vchunk)
                 .has_value());

        auto callContext = MakeIntrusive<TCallContext>(static_cast<ui64>(0));
        auto request =
            std::make_shared<TWriteBlocksLocalRequest>(TRequestHeaders{
                .VolumeConfig = PartitionDirectService->GetVolumeConfig(),
                .RequestId = 1,
                .Range = range});
        request->Sglist = MakeSgList();

        auto future =
            vchunk->WriteBlocksLocal(callContext, request, NWilson::TTraceId());

        // GenerateLsn + RegisterInflightWrite happen as the write is
        // dispatched, so the safe barrier is held at the generated lsn (123)
        // right away.
        UNIT_ASSERT_VALUES_EQUAL(
            true,
            WaitWriteRequests(3, TDuration::Seconds(10)));
        UNIT_ASSERT_VALUES_EQUAL(
            123,
            *GetSafeBarrierOnExecutor(
                DirectBlockGroup->GetExecutor(),
                *vchunk));

        // Acknowledging the PBuffer writes does not release the barrier: the
        // entry stays inflight until it is flushed and erased.
        SetWriteResult(TDBGWriteBlocksResponse{.Error = MakeError(S_OK)}, true);
        const auto& result = future.GetValue(TDuration::Seconds(10));
        UNIT_ASSERT_VALUES_EQUAL_C(
            S_OK,
            result.Error.GetCode(),
            FormatError(result.Error));
        UNIT_ASSERT_VALUES_EQUAL(
            123,
            *GetSafeBarrierOnExecutor(
                DirectBlockGroup->GetExecutor(),
                *vchunk));

        vchunk->Stop().GetValue(TDuration::Seconds(10));
    }

    // Until the vchunk finishes restoring its dirty map from the PBuffers,
    // its pre-flush records exist only in the PBuffers and are not inflight.
    // Reporting "no constraint" (nullopt) in that window is indistinguishable
    // from an idle vchunk, so FinishPBufferCleanup would skip it and a
    // tablet-wide barrier erase could wipe the very records the restore is
    // about to return. An un-restored vchunk must report the blocking bound
    // (0) instead; cleanup skips its tick on it.
    Y_UNIT_TEST_F(
        ShouldConstrainCleanupBarrierUntilRestoreCompletes,
        TBaseFixture)
    {
        Init();

        // Keep the restore pending: the vchunk stays not-ready.
        auto neverResolvePromise =
            NThreading::NewPromise<TDBGRestoreResponse>();
        DirectBlockGroup->RestoreDBGPBuffersHandler =
            [neverResolvePromise](const auto& vChunkIndex) mutable
        {
            Y_UNUSED(vChunkIndex);
            return neverResolvePromise.GetFuture();
        };

        auto vchunk = std::make_shared<TVChunk>(
            Runtime->GetActorSystem(0),
            PartitionDirectService.get(),
            VChunkConfig,
            DirectBlockGroup,
            3,   // syncRequestsBatchSize
            DefaultVChunkSize,
            Counters);
        vchunk->Start();

        DrainExecutor(DirectBlockGroup->GetExecutor());
        UNIT_ASSERT_EQUAL(false, IsDirtyMapReady(*vchunk));

        const auto barrierWhileRestoring =
            GetSafeBarrierOnExecutor(DirectBlockGroup->GetExecutor(), *vchunk);

        // Resolve the restore; with an empty dirty map and restore complete
        // the vchunk stops constraining the cleanup.
        RunOnExecutor(
            DirectBlockGroup->GetExecutor(),
            [&]() -> bool
            {
                InvokeUpdateDirtyMap(
                    *vchunk,
                    TDBGRestoreResponse{.Error = MakeError(S_OK)});
                return true;
            });
        const auto barrierAfterRestore =
            GetSafeBarrierOnExecutor(DirectBlockGroup->GetExecutor(), *vchunk);

        vchunk->Stop().GetValue(TDuration::Seconds(10));

        UNIT_ASSERT_C(
            barrierWhileRestoring.has_value(),
            "vchunk with a pending restore reported 'no constraint' to the "
            "cleanup barrier gather");
        UNIT_ASSERT_VALUES_EQUAL(0, *barrierWhileRestoring);
        UNIT_ASSERT(!barrierAfterRestore.has_value());
    }

    Y_UNIT_TEST_F(ShouldApplyHostChangesOnlyAfterEachCommit, TBaseFixture)
    {
        Init();
        auto vchunk = std::make_shared<TVChunk>(
            Runtime->GetActorSystem(0),
            PartitionDirectService.get(),
            VChunkConfig,
            DirectBlockGroup,
            3,
            DefaultVChunkSize,
            Counters);
        vchunk->Start();

        auto ready = NewPromise<void>();
        auto wait = ready.GetFuture();
        DirectBlockGroup->GetExecutor()->ExecuteSimple(
            [vchunk, ready]() mutable
            {
                vchunk->SetHostState(0, EHostState::TemporaryOffline);
                vchunk->SetHostState(0, EHostState::Online);
                vchunk->SetHostState(1, EHostState::TemporaryOffline);
                ready.SetValue();
            });
        wait.GetValue(TDuration::Seconds(10));

        UNIT_ASSERT(ScheduledTasks.empty());
        auto check = [&](TStringBuf enabled)
        {
            UNIT_ASSERT_STRING_CONTAINS(
                AccessConfig(*vchunk).DebugPrint(),
                enabled);
        };
        check("Enabled{+++++}");
        CommitConfig();
        check("Enabled{-++++}");
        CommitConfig();
        check("Enabled{+++++}");
        CommitConfig();
        check("Enabled{+-+++}");
        UNIT_ASSERT(ConfigCommits.empty());
        vchunk->Stop().GetValue(TDuration::Seconds(10));
    }

    Y_UNIT_TEST_F(ShouldSwitchHostToTemporaryOfflineAndBack, TBaseFixture)
    {
        Init();

        auto vchunk = std::make_shared<TVChunk>(
            Runtime->GetActorSystem(0),
            PartitionDirectService.get(),
            VChunkConfig,
            DirectBlockGroup,
            3,   // syncRequestsBatchSize
            DefaultVChunkSize,
            Counters);
        vchunk->Start();

        // Call SetHostState(TemporaryOffline)
        {
            TPromise<void> ready = NewPromise();
            auto wait = ready.GetFuture();
            DirectBlockGroup->GetExecutor()->ExecuteSimple(
                [&]()
                {
                    vchunk->SetHostState(0, EHostState::TemporaryOffline);
                    ready.SetValue();
                });
            wait.GetValue(TDuration::Seconds(10));
        }

        // Config should stay the same since new config is not persisted yet.
        UNIT_ASSERT_VALUES_EQUAL(
            "[0/100] "
            "PBuffer{Primary;Primary;Primary;HandOff;HandOff} "
            "DDisk{Primary;Primary;Primary;None;None} "
            "Enabled{+++++}",
            AccessConfig(*vchunk).DebugPrint());

        // DirtyMap config should stay the same too.
        UNIT_ASSERT_VALUES_EQUAL(
            "H0*{Operational,32768,32768};"
            "H1*{Operational,32768,32768};"
            "H2*{Operational,32768,32768};"
            "H3+{Disabled,0,0};"
            "H4+{Disabled,0,0};",
            AccessBlocksDirtyMap(*vchunk).DebugPrintDDiskState());

        CommitConfig();

        // Config should be updated.
        UNIT_ASSERT_VALUES_EQUAL(
            "[0/100] "
            "PBuffer{Primary;Primary;Primary;HandOff;HandOff} "
            "DDisk{Primary;Primary;Primary;None;None} "
            "Enabled{-++++}",
            AccessConfig(*vchunk).DebugPrint());

        // DirtyMap config should be updated.
        UNIT_ASSERT_VALUES_EQUAL(
            "H0-{Operational,32768,32768};"
            "H1*{Operational,32768,32768};"
            "H2*{Operational,32768,32768};"
            "H3+{Disabled,0,0};"
            "H4+{Disabled,0,0};",
            AccessBlocksDirtyMap(*vchunk).DebugPrintDDiskState());

        // Call SetHostState(Online)
        {
            TPromise<void> ready = NewPromise();
            auto wait = ready.GetFuture();
            DirectBlockGroup->GetExecutor()->ExecuteSimple(
                [&]()
                {
                    vchunk->SetHostState(0, EHostState::Online);
                    ready.SetValue();
                });
            wait.GetValue(TDuration::Seconds(10));
        }

        CommitConfig();

        // Config should be updated.
        UNIT_ASSERT_VALUES_EQUAL(
            "[0/100] "
            "PBuffer{Primary;Primary;Primary;HandOff;HandOff} "
            "DDisk{Primary;Primary;Primary;None;None} "
            "Enabled{+++++}",
            AccessConfig(*vchunk).DebugPrint());

        // DirtyMap config should be updated.
        UNIT_ASSERT_VALUES_EQUAL(
            "H0*{Operational,32768,32768};"
            "H1*{Operational,32768,32768};"
            "H2*{Operational,32768,32768};"
            "H3+{Disabled,0,0};"
            "H4+{Disabled,0,0};",
            AccessBlocksDirtyMap(*vchunk).DebugPrintDDiskState());

        auto onStop = vchunk->Stop();
        onStop.GetValue(TDuration::Seconds(10));
    }

    Y_UNIT_TEST_F(ShouldAppendHostAndGrowDirtyMap, TBaseFixture)
    {
        Init();

        auto vchunk = std::make_shared<TVChunk>(
            Runtime->GetActorSystem(0),
            PartitionDirectService.get(),
            VChunkConfig,
            DirectBlockGroup,
            3,
            DefaultVChunkSize,
            Counters);
        vchunk->Start();

        UNIT_ASSERT_VALUES_EQUAL(
            DirectBlockGroupHostCount,
            AccessConfig(*vchunk).GetHostCount());

        {
            TPromise<void> ready = NewPromise();
            auto wait = ready.GetFuture();
            DirectBlockGroup->GetExecutor()->ExecuteSimple(
                [&]()
                {
                    vchunk->OnHostAppended(DirectBlockGroupHostCount + 1);
                    ready.SetValue();
                });
            wait.GetValue(TDuration::Seconds(10));
        }

        UNIT_ASSERT_VALUES_EQUAL(
            DirectBlockGroupHostCount,
            AccessConfig(*vchunk).GetHostCount());

        UNIT_ASSERT_STRING_CONTAINS(
            AccessBlocksDirtyMap(*vchunk).DebugPrintDDiskState(),
            "H5-{Disabled,0,0}");

        CommitConfig();

        UNIT_ASSERT_VALUES_EQUAL(
            DirectBlockGroupHostCount + 1,
            AccessConfig(*vchunk).GetHostCount());
        UNIT_ASSERT_STRING_CONTAINS(
            AccessConfig(*vchunk).DebugPrint(),
            "PBuffer{Primary;Primary;Primary;HandOff;HandOff;None}");
        UNIT_ASSERT_STRING_CONTAINS(
            AccessConfig(*vchunk).DebugPrint(),
            "DDisk{Primary;Primary;Primary;None;None;None}");
        UNIT_ASSERT_STRING_CONTAINS(
            AccessConfig(*vchunk).DebugPrint(),
            "Enabled{+++++-}");

        UNIT_ASSERT_STRING_CONTAINS(
            AccessBlocksDirtyMap(*vchunk).DebugPrintDDiskState(),
            "H5-{Disabled,0,0}");

        auto onStop = vchunk->Stop();
        onStop.GetValue(TDuration::Seconds(10));
    }

    Y_UNIT_TEST_F(ShouldQueueEachHostOnceWhileCommitsArePending, TBaseFixture)
    {
        Init();
        auto vchunk = std::make_shared<TVChunk>(
            Runtime->GetActorSystem(0),
            PartitionDirectService.get(),
            VChunkConfig,
            DirectBlockGroup,
            3,
            DefaultVChunkSize,
            Counters);
        vchunk->Start();

        const auto grow = [&](size_t target)
        {
            auto ready = NewPromise<void>();
            auto wait = ready.GetFuture();
            DirectBlockGroup->GetExecutor()->ExecuteSimple(
                [vchunk, target, ready]() mutable
                {
                    // Mirror GrowVChunkToConnections on each AddHost.
                    const auto count = vchunk->GetConfig().GetHostCount();
                    for (size_t i = count + 1; i <= target; ++i) {
                        vchunk->OnHostAppended(i);
                    }
                    ready.SetValue();
                });
            wait.GetValue(TDuration::Seconds(10));
        };

        const auto initial = DirectBlockGroupHostCount;
        grow(initial + 1);
        grow(initial + 2);
        UNIT_ASSERT_VALUES_EQUAL(initial, AccessConfig(*vchunk).GetHostCount());
        UNIT_ASSERT_VALUES_EQUAL(
            initial + 2,
            AccessBlocksDirtyMap(*vchunk).GetHostCount());

        CommitConfig();
        UNIT_ASSERT_VALUES_EQUAL(
            initial + 1,
            AccessConfig(*vchunk).GetHostCount());
        grow(initial + 3);
        UNIT_ASSERT_VALUES_EQUAL(
            initial + 3,
            AccessBlocksDirtyMap(*vchunk).GetHostCount());
        CommitConfig();
        UNIT_ASSERT_VALUES_EQUAL(
            initial + 2,
            AccessConfig(*vchunk).GetHostCount());
        CommitConfig();
        UNIT_ASSERT_VALUES_EQUAL(
            initial + 3,
            AccessConfig(*vchunk).GetHostCount());
        UNIT_ASSERT(ConfigCommits.empty());
        vchunk->Stop().GetValue(TDuration::Seconds(10));
    }

    Y_UNIT_TEST_F(ShouldKeepWatermarkOnCopyWriteError, TCopyCommitFixture)
    {
        StartLastCopyRange();
        FinishCopyWithPendingCommits(1, EHostState::TemporaryOffline, E_FAIL);

        const auto watermark = AccessConfig(*VChunk).GetWatermark(0);
        UNIT_ASSERT(watermark);
        UNIT_ASSERT_VALUES_EQUAL(DefaultVChunkSize - CopyRangeSize, *watermark);

        // Other commits must not bypass the delay. The retry only has to
        // copy the last range, then wait for its own configuration commit.
        UNIT_ASSERT(ReadPromises.empty());
        UNIT_ASSERT_VALUES_EQUAL(1, ScheduledTasks.size());
        UNIT_ASSERT(ScheduledTasks.front().Delay > TDuration::Zero());
        RunScheduledTasks().GetValue(TDuration::Seconds(10));
        UNIT_ASSERT(WaitReadRequests(1, TDuration::Seconds(10)));
        SetReadResult({.Error = MakeError(S_OK)}, true);
        UNIT_ASSERT(WaitWriteRequests(1, TDuration::Seconds(10)));
        SetWriteResult({.Error = MakeError(S_OK)}, true);
        CommitConfig();
        UNIT_ASSERT(!AccessConfig(*VChunk).GetWatermark(0));
        VChunk->Stop().GetValue(TDuration::Seconds(10));
    }

    Y_UNIT_TEST_F(ShouldSkipCopyRetryAfterStop, TCopyCommitFixture)
    {
        StartLastCopyRange();
        FinishCopyWithPendingCommits(1, EHostState::TemporaryOffline, E_FAIL);

        UNIT_ASSERT_VALUES_EQUAL(1, ScheduledTasks.size());
        VChunk->Stop().GetValue(TDuration::Seconds(10));
        RunScheduledTasks().GetValue(TDuration::Seconds(10));
        UNIT_ASSERT(ReadPromises.empty());
        UNIT_ASSERT(ConfigCommits.empty());
    }

    Y_UNIT_TEST_F(ShouldSkipCopyRetryAfterReassignment, TCopyCommitFixture)
    {
        StartLastCopyRange();
        FinishCopyWithPendingCommits(0, EHostState::Offline, E_FAIL);

        // The new assignment already has one outstanding read. Firing the
        // old retry must not replace its copier or start another read.
        UNIT_ASSERT_VALUES_EQUAL(1, ScheduledTasks.size());
        UNIT_ASSERT_VALUES_EQUAL(1, ReadPromises.size());
        RunScheduledTasks().GetValue(TDuration::Seconds(10));
        UNIT_ASSERT_VALUES_EQUAL(1, ReadPromises.size());
        StopAndDrainCopyRead();
    }

    Y_UNIT_TEST_F(ShouldIgnoreCopyFromPreviousAssignment, TCopyCommitFixture)
    {
        StartLastCopyRange();
        FinishCopyWithPendingCommits(0, EHostState::Offline, S_OK);

        const auto watermark = AccessConfig(*VChunk).GetWatermark(0);
        UNIT_ASSERT(watermark);
        UNIT_ASSERT_VALUES_EQUAL(0, *watermark);
        StopAndDrainCopyRead();
    }

    Y_UNIT_TEST_F(ShouldSwitchHostToOfflineAndBack, TBaseFixture)
    {
        Init();

        DirectBlockGroup->ReadBlocksFromDDiskHandler = [&]   //
            (ui32 vChunkIndex,
             THostIndex hostIndex,
             TBlockRange64 range,
             const TGuardedSgList& guardedSglist,
             const NWilson::TTraceId& traceId)
        {
            Y_UNUSED(vChunkIndex);

            Y_UNUSED(range);
            Y_UNUSED(guardedSglist);
            Y_UNUSED(traceId);

            // Should not read from offline host.
            UNIT_ASSERT_VALUES_UNEQUAL(0, hostIndex);

            auto promise = NewPromise<TDBGReadBlocksResponse>();
            auto future = promise.GetFuture();
            auto guard = TGuard(PromisesGuard);
            ReadPromises.push_back(std::move(promise));
            return future;
        };

        DirectBlockGroup->WriteBlocksToDDiskHandler = [&]   //
            (ui32 vChunkIndex,
             THostIndex hostIndex,
             TBlockRange64 range,
             const TGuardedSgList& guardedSglist,
             const NWilson::TTraceId& traceId)
        {
            Y_UNUSED(vChunkIndex);

            Y_UNUSED(range);
            Y_UNUSED(guardedSglist);
            Y_UNUSED(traceId);

            // Should write to fresh host.
            UNIT_ASSERT_VALUES_EQUAL(3, hostIndex);

            auto promise = NewPromise<TDBGWriteBlocksResponse>();
            auto future = promise.GetFuture();
            auto guard = TGuard(PromisesGuard);
            WritePromises.push_back(std::move(promise));
            return future;
        };

        auto vchunk = std::make_shared<TVChunk>(
            Runtime->GetActorSystem(0),
            PartitionDirectService.get(),
            VChunkConfig,
            DirectBlockGroup,
            3,   // syncRequestsBatchSize
            DefaultVChunkSize,
            Counters);
        vchunk->Start();

        // Call SetHostState(Offline)
        {
            TPromise<void> ready = NewPromise();
            auto wait = ready.GetFuture();
            DirectBlockGroup->GetExecutor()->ExecuteSimple(
                [&]()
                {
                    vchunk->SetHostState(0, EHostState::Offline);
                    ready.SetValue();
                });
            wait.GetValue(TDuration::Seconds(10));
        }

        // Config should stay the same since new config is not persisted yet.
        UNIT_ASSERT_VALUES_EQUAL(
            "[0/100] "
            "PBuffer{Primary;Primary;Primary;HandOff;HandOff} "
            "DDisk{Primary;Primary;Primary;None;None} "
            "Enabled{+++++}",
            AccessConfig(*vchunk).DebugPrint());

        // DirtyMap config should stay the same too.
        UNIT_ASSERT_VALUES_EQUAL(
            "H0*{Operational,32768,32768};"
            "H1*{Operational,32768,32768};"
            "H2*{Operational,32768,32768};"
            "H3+{Disabled,0,0};"
            "H4+{Disabled,0,0};",
            AccessBlocksDirtyMap(*vchunk).DebugPrintDDiskState());

        CommitConfig();

        // Config should be updated.
        UNIT_ASSERT_VALUES_EQUAL(
            "[0/100] "
            "PBuffer{HandOff;Primary;Primary;Primary;HandOff} "
            "DDisk{None;Primary;Primary;Primary;None} "
            "Enabled{-+++[0]+}",
            AccessConfig(*vchunk).DebugPrint());

        // DirtyMap config should be updated.
        UNIT_ASSERT_VALUES_EQUAL(
            "H0-{Disabled,0,0};"
            "H1*{Operational,32768,32768};"
            "H2*{Operational,32768,32768};"
            "H3*{Fresh,0,256};"
            "H4+{Disabled,0,0};",
            AccessBlocksDirtyMap(*vchunk).DebugPrintDDiskState());

        // Call SetHostState(Online)
        {
            TPromise<void> ready = NewPromise();
            auto wait = ready.GetFuture();
            DirectBlockGroup->GetExecutor()->ExecuteSimple(
                [&]()
                {
                    vchunk->SetHostState(0, EHostState::Online);
                    ready.SetValue();
                });
            wait.GetValue(TDuration::Seconds(10));
        }

        CommitConfig();

        // Config should be updated.
        UNIT_ASSERT_VALUES_EQUAL(
            "[0/100] "
            "PBuffer{HandOff;Primary;Primary;Primary;HandOff} "
            "DDisk{None;Primary;Primary;Primary;None} "
            "Enabled{++++[0]+}",
            AccessConfig(*vchunk).DebugPrint());

        // DirtyMap config should be updated.
        UNIT_ASSERT_VALUES_EQUAL(
            "H0+{Disabled,0,0};"
            "H1*{Operational,32768,32768};"
            "H2*{Operational,32768,32768};"
            "H3*{Fresh,0,256};"
            "H4+{Disabled,0,0};",
            AccessBlocksDirtyMap(*vchunk).DebugPrintDDiskState());

        // Execute copier reads and writes.
        for (size_t i = 0; i < VChunkBlockCount / BlocksPerCopy; ++i) {
            WaitReadRequests(1, TDuration::Seconds(10));
            SetReadResult({.Error = MakeError(S_OK)}, true);

            WaitWriteRequests(1, TDuration::Seconds(10));
            SetWriteResult({.Error = MakeError(S_OK)}, true);
        }

        // Waiting for the coping to be completed.
        CommitConfig();

        // Config should be updated.
        UNIT_ASSERT_VALUES_EQUAL(
            "[0/100] "
            "PBuffer{HandOff;Primary;Primary;Primary;HandOff} "
            "DDisk{None;Primary;Primary;Primary;None} "
            "Enabled{+++++}",
            AccessConfig(*vchunk).DebugPrint());

        // DirtyMap config should be updated.
        UNIT_ASSERT_VALUES_EQUAL(
            "H0+{Disabled,0,0};"
            "H1*{Operational,32768,32768};"
            "H2*{Operational,32768,32768};"
            "H3*{Operational,32768,32768};"
            "H4+{Disabled,0,0};",
            AccessBlocksDirtyMap(*vchunk).DebugPrintDDiskState());

        auto onStop = vchunk->Stop();
        onStop.GetValue(TDuration::Seconds(10));
    }

    // ReadBlocksLocal / WriteBlocksLocal are blocked while DirtyMapReady
    // is false and resume after UpdateDirtyMap fires on the executor thread.
    Y_UNIT_TEST_F(ShouldBlockLocalIoUntilDirtyMapReady, TBaseFixture)
    {
        Init();

        // Override the restore handler to keep DirtyMapReady == false: the
        // future is never resolved, so the vchunk subscription callback never
        // fires during the "before" phase of the test.
        auto neverResolvePromise =
            NThreading::NewPromise<TDBGRestoreResponse>();
        DirectBlockGroup->RestoreDBGPBuffersHandler =
            [neverResolvePromise](const auto& vChunkIndex) mutable
        {
            Y_UNUSED(vChunkIndex);
            return neverResolvePromise.GetFuture();
        };

        const TBlockRange64 range = TBlockRange64::WithLength(0, 1);
        ExpectedRange = range;
        RangeData = GenerateRandomString(BlockSize * range.Size());

        auto vchunk = std::make_shared<TVChunk>(
            Runtime->GetActorSystem(0),
            PartitionDirectService.get(),
            VChunkConfig,
            DirectBlockGroup,
            3,   // syncRequestsBatchSize
            DefaultVChunkSize,
            Counters);
        vchunk->Start();

        // Drain executor: DoStart has subscribed to the restore future; since
        // that future is pending, DirtyMapReady stays false.
        DrainExecutor(DirectBlockGroup->GetExecutor());
        UNIT_ASSERT_EQUAL(false, IsDirtyMapReady(*vchunk));

        // Submit write - coroutine suspends on WaitFor(DirtyMapReadyFuture).
        auto callContext = MakeIntrusive<TCallContext>(static_cast<ui64>(0));
        auto writeRequest =
            std::make_shared<TWriteBlocksLocalRequest>(TRequestHeaders{
                .VolumeConfig = PartitionDirectService->GetVolumeConfig(),
                .RequestId = 1,
                .Range = range});
        writeRequest->Sglist = MakeSgList();
        auto writeFuture = vchunk->WriteBlocksLocal(
            callContext,
            writeRequest,
            NWilson::TTraceId());

        // Submit read - also suspends.
        TString readBuffer(BlockSize * range.Size(), '\0');
        auto readRequest =
            std::make_shared<TReadBlocksLocalRequest>(TRequestHeaders{
                .VolumeConfig = PartitionDirectService->GetVolumeConfig(),
                .RequestId = 2,
                .Range = range});
        readRequest->Sglist = TGuardedSgList(
            TSgList{TBlockDataRef{readBuffer.data(), readBuffer.size()}});
        auto readFuture = vchunk->ReadBlocksLocal(
            callContext,
            readRequest,
            NWilson::TTraceId());

        // Drain: both coroutines are now suspended inside WaitFor
        DrainExecutor(DirectBlockGroup->GetExecutor());
        UNIT_ASSERT(!writeFuture.HasValue());
        UNIT_ASSERT(!readFuture.HasValue());

        // resolves DirtyMapReady promise and unblocks both suspended coroutines
        RunOnExecutor(
            DirectBlockGroup->GetExecutor(),
            [&]() -> bool
            {
                InvokeUpdateDirtyMap(
                    *vchunk,
                    TDBGRestoreResponse{.Error = MakeError(S_OK)});
                return true;
            });

        // Write resumed: wait for three PBuffer write requests and complete
        // them.
        UNIT_ASSERT_VALUES_EQUAL(
            true,
            WaitWriteRequests(3, TDuration::Seconds(10)));
        SetWriteResult(TDBGWriteBlocksResponse{.Error = MakeError(S_OK)}, true);

        const auto& writeResult = writeFuture.GetValue(TDuration::Seconds(10));
        UNIT_ASSERT_VALUES_EQUAL_C(
            S_OK,
            writeResult.Error.GetCode(),
            FormatError(writeResult.Error));

        // Read resumed: wait for one DDisk read and complete it.
        UNIT_ASSERT_VALUES_EQUAL(
            true,
            WaitReadRequests(1, TDuration::Seconds(10)));
        SetReadResult(TDBGReadBlocksResponse{.Error = MakeError(S_OK)}, true);

        const auto& readResult = readFuture.GetValue(TDuration::Seconds(10));
        UNIT_ASSERT_VALUES_EQUAL_C(
            S_OK,
            readResult.Error.GetCode(),
            FormatError(readResult.Error));

        auto onStop = vchunk->Stop();
        onStop.GetValue(TDuration::Seconds(10));
    }

    // A second UpdateDirtyMap call (resync path) must
    // not try to SetValue on an already-resolved DirtyMapReady promise (which
    // would raise an exception), and operations issued afterwards must complete
    // immediately.
    Y_UNIT_TEST_F(ShouldNotRecreateDirtyMapPromiseOnResync, TBaseFixture)
    {
        Init();

        // Default handler returns an immediately-resolved future, so
        // DirtyMapReady becomes true inside DoStart.

        const TBlockRange64 range = TBlockRange64::WithLength(0, 1);
        ExpectedRange = range;
        RangeData = GenerateRandomString(BlockSize * range.Size());

        auto vchunk = std::make_shared<TVChunk>(
            Runtime->GetActorSystem(0),
            PartitionDirectService.get(),
            VChunkConfig,
            DirectBlockGroup,
            3,   // syncRequestsBatchSize
            DefaultVChunkSize,
            Counters);
        vchunk->Start();

        // Drain: the restore callback fires synchronously (future was already
        // resolved) and sets DirtyMapReady = true
        DrainExecutor(DirectBlockGroup->GetExecutor());
        UNIT_ASSERT_EQUAL(true, IsDirtyMapReady(*vchunk));

        // This must NOT call SetValue on the already-resolved one-shot promise
        RunOnExecutor(
            DirectBlockGroup->GetExecutor(),
            [&]() -> bool
            {
                InvokeUpdateDirtyMap(
                    *vchunk,
                    TDBGRestoreResponse{.Error = MakeError(S_OK)});
                return true;
            });

        // Operations issued after the second update must not block
        auto callContext = MakeIntrusive<TCallContext>(static_cast<ui64>(0));
        auto writeRequest =
            std::make_shared<TWriteBlocksLocalRequest>(TRequestHeaders{
                .VolumeConfig = PartitionDirectService->GetVolumeConfig(),
                .RequestId = 1,
                .Range = range});
        writeRequest->Sglist = MakeSgList();
        auto writeFuture = vchunk->WriteBlocksLocal(
            callContext,
            writeRequest,
            NWilson::TTraceId());

        UNIT_ASSERT_VALUES_EQUAL(
            true,
            WaitWriteRequests(3, TDuration::Seconds(10)));
        SetWriteResult(TDBGWriteBlocksResponse{.Error = MakeError(S_OK)}, true);

        const auto& writeResult = writeFuture.GetValue(TDuration::Seconds(10));
        UNIT_ASSERT_VALUES_EQUAL_C(
            S_OK,
            writeResult.Error.GetCode(),
            FormatError(writeResult.Error));

        auto onStop = vchunk->Stop();
        onStop.GetValue(TDuration::Seconds(10));
    }
}

////////////////////////////////////////////////////////////////////////////////

}   // namespace NYdb::NBS::NBlockStore::NStorage::NPartitionDirect
