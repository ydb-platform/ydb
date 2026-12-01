#include "inflight_info.h"

#include "pbuffer_key_test_helpers.h"

#include <library/cpp/testing/unittest/registar.h>

namespace NYdb::NBS::NBlockStore::NStorage::NPartitionDirect {

namespace {

////////////////////////////////////////////////////////////////////////////////

struct TTestReadyQueue: public IReadyQueue
{
    [[nodiscard]] TPBufferKey GetPBufferKey(
        const TInflightInfo& inflight) const override
    {
        Y_UNUSED(inflight);
        return MakeKey(123);
    }

    void Register(const TInflightInfo& inflight, EQueueType queueType) override
    {
        const auto pBufferKey = GetPBufferKey(inflight);
        switch (queueType) {
            case IReadyQueue::EQueueType::Clone: {
                ReadyToClone.insert(pBufferKey);

                ReadyToFlush.erase(pBufferKey);
                ReadyToErase.erase(pBufferKey);
                break;
            }
            case IReadyQueue::EQueueType::Flush: {
                ReadyToFlush.insert(pBufferKey);

                ReadyToClone.erase(pBufferKey);
                ReadyToErase.erase(pBufferKey);
                break;
            }
            case IReadyQueue::EQueueType::Erase: {
                ReadyToErase.insert(pBufferKey);

                ReadyToClone.erase(pBufferKey);
                ReadyToFlush.erase(pBufferKey);
                break;
            }
        }
    }

    void UnRegister(
        const TInflightInfo& inflight,
        EQueueType queueType) override
    {
        const auto pBufferKey = GetPBufferKey(inflight);
        switch (queueType) {
            case IReadyQueue::EQueueType::Clone: {
                ReadyToClone.erase(pBufferKey);
                break;
            }
            case IReadyQueue::EQueueType::Flush: {
                ReadyToFlush.erase(pBufferKey);
                break;
            }
            case IReadyQueue::EQueueType::Erase: {
                ReadyToErase.erase(pBufferKey);
                break;
            }
        }
    }

    void InflightFlushFinished(
        const TInflightInfo& inflight,
        THostIndex host) override
    {
        const auto pBufferKey = GetPBufferKey(inflight);
        ++InflightFlushFinishedCalls[pBufferKey];
        InflightFlushFinishedHosts[pBufferKey].Set(host);
    }

    void FlushCompleted(
        const TInflightInfo& inflight,
        THostMask ddisks) override
    {
        const auto pBufferKey = GetPBufferKey(inflight);
        ++FlushCompletedCalls[pBufferKey];
        FlushCompletions[pBufferKey] = ddisks;
    }

    void DataToPBufferAdded(
        const TInflightInfo& inflight,
        THostIndex host,
        EPBufferCounter counter) override
    {
        Y_UNUSED(inflight);
        PBufferCounters[host][counter] += ByteCount;
    }

    void DataFromPBufferReleased(
        const TInflightInfo& inflight,
        THostIndex host,
        EPBufferCounter counter) override
    {
        Y_UNUSED(inflight);
        PBufferCounters[host][counter] -= ByteCount;
    }

    size_t GetTotalBytes(THostIndex host)
    {
        return PBufferCounters[host][EPBufferCounter::Total];
    }

    [[nodiscard]] bool HasFlushCompleted(TPBufferKey pBufferKey) const
    {
        return FlushCompletions.contains(pBufferKey);
    }

    [[nodiscard]] TString GetFlushCompletedMask(TPBufferKey pBufferKey) const
    {
        auto it = FlushCompletions.find(pBufferKey);
        return it == FlushCompletions.end() ? "" : it->second.Print();
    }

    [[nodiscard]] size_t GetFlushCompletedCalls(TPBufferKey pBufferKey) const
    {
        auto it = FlushCompletedCalls.find(pBufferKey);
        return it == FlushCompletedCalls.end() ? 0 : it->second;
    }

    [[nodiscard]] size_t GetInflightFlushFinishedCalls(
        TPBufferKey pBufferKey) const
    {
        auto it = InflightFlushFinishedCalls.find(pBufferKey);
        return it == InflightFlushFinishedCalls.end() ? 0 : it->second;
    }

    size_t GetLockedBytes(THostIndex host)
    {
        return PBufferCounters[host][EPBufferCounter::Locked];
    }

    [[nodiscard]] bool IsReadyToEraseContains(TPBufferKey pBufferKey) const
    {
        return ReadyToErase.contains(pBufferKey);
    }

    THashSet<TPBufferKey> ReadyToClone;
    THashSet<TPBufferKey> ReadyToFlush;
    THashSet<TPBufferKey> ReadyToErase;
    THashMap<TPBufferKey, THostMask> FlushCompletions;
    THashMap<TPBufferKey, size_t> FlushCompletedCalls;
    THashMap<TPBufferKey, size_t> InflightFlushFinishedCalls;
    THashMap<TPBufferKey, THostMask> InflightFlushFinishedHosts;
    TMap<THostIndex, TMap<EPBufferCounter, size_t>> PBufferCounters;

    static constexpr size_t ByteCount = 4096;
};

// The default set of DDisk hosts a write is expected to be flushed to. Three
// hosts satisfy the quorum (QuorumDirectBlockGroupHostCount == 3).
THostMask MakeDDisks(size_t hostCount = 3)
{
    return THostMask::MakeAll(hostCount);
}

THostMask MakePrimaryHosts(size_t hostCount = 3)
{
    return THostMask::MakeAll(hostCount);
}

// Drives an inflight from PBufferWritten through a full flush of all
// `hostCount` hosts, leaving it in PBufferFlushed.
void FlushAll(TInflightInfo& inflightInfo)
{
    auto ddisks = MakeDDisks();
    for (THostIndex host: ddisks) {
        THostIndex result = inflightInfo.RequestFlush(host);
        UNIT_ASSERT_VALUES_UNEQUAL(InvalidHostIndex, result);
    }
    for (THostIndex host: ddisks) {
        inflightInfo.ConfirmFlush(host);
    }
}

// Erases all `hostCount` hosts, moving a flushed inflight to PBufferErased.
void EraseAll(TInflightInfo& inflightInfo)
{
    auto pbuffers = inflightInfo.GetEraseNeeded();

    for (THostIndex host: pbuffers) {
        inflightInfo.RequestErase(host);
    }
    for (THostIndex host: pbuffers) {
        inflightInfo.ConfirmErase(host);
    }
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE(TInflightInfoTests)
{
    Y_UNIT_TEST(ShouldHandleRestore)
    {
        TTestReadyQueue readyQueue;
        TInflightInfo inflightInfo(
            &readyQueue,
            MakeDDisks(),
            THostMask::MakeEmpty());
        inflightInfo.RestorePBuffer(THostIndex{0});
        UNIT_ASSERT_VALUES_EQUAL(
            true,
            readyQueue.ReadyToClone.contains(MakeKey(123)));
        UNIT_ASSERT_VALUES_EQUAL(
            TInflightInfo::EState::PBufferIncompleteWrite,
            inflightInfo.GetState());

        // Restoring a second PBuffer does not yet reach the quorum (3 hosts).
        inflightInfo.RestorePBuffer(THostIndex{1});
        UNIT_ASSERT_VALUES_EQUAL(
            true,
            readyQueue.ReadyToClone.contains(MakeKey(123)));
        UNIT_ASSERT_VALUES_EQUAL(
            TInflightInfo::EState::PBufferIncompleteWrite,
            inflightInfo.GetState());

        // Third PBuffer reaches the quorum: switches to Written and the
        // pBufferKey moves from the clone queue to the flush queue.
        inflightInfo.RestorePBuffer(THostIndex{2});
        UNIT_ASSERT_VALUES_EQUAL(
            false,
            readyQueue.ReadyToClone.contains(MakeKey(123)));
        UNIT_ASSERT_VALUES_EQUAL(
            true,
            readyQueue.ReadyToFlush.contains(MakeKey(123)));
        UNIT_ASSERT_VALUES_EQUAL(
            TInflightInfo::EState::PBufferWritten,
            inflightInfo.GetState());
    }

    Y_UNIT_TEST(ShouldHandleConfirmedWrite)
    {
        TTestReadyQueue readyQueue;
        TInflightInfo inflightInfo(
            &readyQueue,
            MakeDDisks(),
            THostMask::MakeEmpty());
        inflightInfo.OnWritten(
            MakePrimaryHosts(),
            MakePrimaryHosts(),
            MakePrimaryHosts());
        UNIT_ASSERT_VALUES_EQUAL(
            true,
            readyQueue.ReadyToFlush.contains(MakeKey(123)));

        // Start flushes
        UNIT_ASSERT_VALUES_EQUAL(
            THostIndex{0},
            inflightInfo.RequestFlush(THostIndex{0}));
        UNIT_ASSERT_VALUES_EQUAL(
            THostIndex{1},
            inflightInfo.RequestFlush(THostIndex{1}));
        UNIT_ASSERT_VALUES_EQUAL(
            THostIndex{2},
            inflightInfo.RequestFlush(THostIndex{2}));

        // Confirm flushes
        inflightInfo.ConfirmFlush(THostIndex{0});
        UNIT_ASSERT_VALUES_EQUAL(
            false,
            readyQueue.ReadyToErase.contains(MakeKey(123)));
        UNIT_ASSERT_VALUES_EQUAL(
            false,
            inflightInfo.GetInflightFlushes().Get(THostIndex{0}));
        UNIT_ASSERT_VALUES_EQUAL(
            1u,
            readyQueue.GetInflightFlushFinishedCalls(MakeKey(123)));
        inflightInfo.ConfirmFlush(THostIndex{1});
        UNIT_ASSERT_VALUES_EQUAL(
            false,
            readyQueue.ReadyToErase.contains(MakeKey(123)));
        inflightInfo.ConfirmFlush(THostIndex{2});
        UNIT_ASSERT_VALUES_EQUAL(
            true,
            readyQueue.ReadyToErase.contains(MakeKey(123)));

        // Check erase requests
        inflightInfo.RequestErase(THostIndex{0});
        inflightInfo.RequestErase(THostIndex{1});
        inflightInfo.RequestErase(THostIndex{2});

        // Confirm erases
        inflightInfo.ConfirmErase(THostIndex{0});
        inflightInfo.ConfirmErase(THostIndex{1});
        inflightInfo.ConfirmErase(THostIndex{2});
        UNIT_ASSERT_VALUES_EQUAL(
            TInflightInfo::EState::PBufferErased,
            inflightInfo.GetState());
    }

    Y_UNIT_TEST(ShouldHandleLock)
    {
        TTestReadyQueue readyQueue;
        TInflightInfo inflightInfo(
            &readyQueue,
            MakeDDisks(),
            THostMask::MakeEmpty());
        inflightInfo.OnWritten(
            MakePrimaryHosts(),
            MakePrimaryHosts(),
            MakePrimaryHosts());
        UNIT_ASSERT_VALUES_EQUAL(
            true,
            readyQueue.ReadyToFlush.contains(MakeKey(123)));

        // Start flushes
        Y_UNUSED(inflightInfo.RequestFlush(THostIndex{0}));
        Y_UNUSED(inflightInfo.RequestFlush(THostIndex{1}));
        Y_UNUSED(inflightInfo.RequestFlush(THostIndex{2}));

        // Confirm two flushes
        inflightInfo.ConfirmFlush(THostIndex{0});
        inflightInfo.ConfirmFlush(THostIndex{1});

        // Check lock/unlock PBuffer
        inflightInfo.LockPBuffer();
        UNIT_ASSERT_VALUES_EQUAL(true, readyQueue.ReadyToErase.empty());

        // Confirm last flush
        inflightInfo.ConfirmFlush(THostIndex{2});
        UNIT_ASSERT_VALUES_EQUAL(true, readyQueue.ReadyToErase.empty());

        inflightInfo.UnlockPBuffer();
        UNIT_ASSERT_VALUES_EQUAL(
            true,
            readyQueue.ReadyToErase.contains(MakeKey(123)));

        // Check erase requests
        inflightInfo.RequestErase(THostIndex{0});
        inflightInfo.RequestErase(THostIndex{1});
        inflightInfo.RequestErase(THostIndex{2});

        // Confirm erases
        inflightInfo.ConfirmErase(THostIndex{0});
        inflightInfo.ConfirmErase(THostIndex{1});
        inflightInfo.ConfirmErase(THostIndex{2});
        UNIT_ASSERT_VALUES_EQUAL(
            TInflightInfo::EState::PBufferErased,
            inflightInfo.GetState());
    }

    Y_UNIT_TEST(ShouldPutToReadyQueueOnFail)
    {
        TTestReadyQueue readyQueue;
        TInflightInfo inflightInfo(
            &readyQueue,
            MakeDDisks(),
            THostMask::MakeEmpty());
        inflightInfo.OnWritten(
            MakePrimaryHosts(),
            MakePrimaryHosts(),
            MakePrimaryHosts());

        // Flush started
        UNIT_ASSERT_VALUES_EQUAL(
            THostIndex{0},
            inflightInfo.RequestFlush(THostIndex{0}));
        UNIT_ASSERT_VALUES_EQUAL(
            THostIndex{1},
            inflightInfo.RequestFlush(THostIndex{1}));
        UNIT_ASSERT_VALUES_EQUAL(
            THostIndex{2},
            inflightInfo.RequestFlush(THostIndex{2}));

        // When a flush fails, the pBufferKey must be queued for a flush again.
        readyQueue.ReadyToFlush.clear();
        inflightInfo.FlushFailed(THostIndex{0});
        UNIT_ASSERT_VALUES_EQUAL(
            true,
            readyQueue.ReadyToFlush.contains(MakeKey(123)));

        // The failed host is no longer inflight.
        UNIT_ASSERT_VALUES_EQUAL(
            false,
            inflightInfo.GetInflightFlushes().Get(THostIndex{0}));

        // Restart flush to host 0
        UNIT_ASSERT_VALUES_EQUAL(
            THostIndex{0},
            inflightInfo.RequestFlush(THostIndex{0}));

        // Confirm flushes
        inflightInfo.ConfirmFlush(THostIndex{0});
        UNIT_ASSERT_VALUES_EQUAL(
            false,
            readyQueue.ReadyToErase.contains(MakeKey(123)));
        inflightInfo.ConfirmFlush(THostIndex{1});
        UNIT_ASSERT_VALUES_EQUAL(
            false,
            readyQueue.ReadyToErase.contains(MakeKey(123)));
        inflightInfo.ConfirmFlush(THostIndex{2});
        UNIT_ASSERT_VALUES_EQUAL(
            4u,
            readyQueue.GetInflightFlushFinishedCalls(MakeKey(123)));
        UNIT_ASSERT_VALUES_EQUAL(
            true,
            readyQueue.ReadyToErase.contains(MakeKey(123)));

        // Erase started
        inflightInfo.RequestErase(THostIndex{0});
        inflightInfo.RequestErase(THostIndex{1});
        inflightInfo.RequestErase(THostIndex{2});

        // When a erase fails, the pBufferKey must be queued for a erase again.
        readyQueue.ReadyToErase.clear();
        inflightInfo.EraseFailed(THostIndex{0});
        UNIT_ASSERT_VALUES_EQUAL(
            true,
            readyQueue.ReadyToErase.contains(MakeKey(123)));

        // Redo the failed erase so the destructor invariants hold.
        inflightInfo.RequestErase(THostIndex{0});
        inflightInfo.ConfirmErase(THostIndex{0});
    }

    Y_UNIT_TEST(ShouldNotRequestFlushToDisabledOrAbsentHost)
    {
        TTestReadyQueue readyQueue;
        // DesiredDDisks = {0, 1, 2}, host 2 disabled.
        TInflightInfo inflightInfo(
            &readyQueue,
            MakeDDisks(),
            THostMask::MakeMask({THostIndex{2}}));
        inflightInfo.OnWritten(
            MakePrimaryHosts(),
            MakePrimaryHosts(),
            MakePrimaryHosts());

        // Flush to a disabled host is refused.
        UNIT_ASSERT_VALUES_EQUAL(
            InvalidHostIndex,
            inflightInfo.RequestFlush(THostIndex{2}));

        // Flush to a host outside DesiredDDisks is refused.
        UNIT_ASSERT_VALUES_EQUAL(
            InvalidHostIndex,
            inflightInfo.RequestFlush(THostIndex{5}));

        // Flush to an enabled desired host succeeds.
        UNIT_ASSERT_VALUES_EQUAL(
            THostIndex{0},
            inflightInfo.RequestFlush(THostIndex{0}));

        // A second flush request to the same host is refused.
        UNIT_ASSERT_VALUES_EQUAL(
            InvalidHostIndex,
            inflightInfo.RequestFlush(THostIndex{0}));
    }

    Y_UNIT_TEST(ShouldCountTotalBytesForRestore)
    {
        TTestReadyQueue readyQueue;
        {
            TInflightInfo inflightInfo(
                &readyQueue,
                MakeDDisks(),
                THostMask::MakeEmpty());
            inflightInfo.RestorePBuffer(THostIndex{0});
            inflightInfo.RestorePBuffer(THostIndex{1});
            inflightInfo.RestorePBuffer(THostIndex{2});

            UNIT_ASSERT_VALUES_EQUAL(
                4096,
                readyQueue.GetTotalBytes(THostIndex{0}));
            UNIT_ASSERT_VALUES_EQUAL(
                4096,
                readyQueue.GetTotalBytes(THostIndex{1}));
            UNIT_ASSERT_VALUES_EQUAL(
                4096,
                readyQueue.GetTotalBytes(THostIndex{2}));

            FlushAll(inflightInfo);
            EraseAll(inflightInfo);
            UNIT_ASSERT_VALUES_EQUAL(
                0,
                readyQueue.GetTotalBytes(THostIndex{0}));
            UNIT_ASSERT_VALUES_EQUAL(
                0,
                readyQueue.GetTotalBytes(THostIndex{1}));
            UNIT_ASSERT_VALUES_EQUAL(
                0,
                readyQueue.GetTotalBytes(THostIndex{2}));
        }
        // Destruction must not release the bytes a second time.
        UNIT_ASSERT_VALUES_EQUAL(0, readyQueue.GetTotalBytes(THostIndex{0}));
        UNIT_ASSERT_VALUES_EQUAL(0, readyQueue.GetTotalBytes(THostIndex{1}));
        UNIT_ASSERT_VALUES_EQUAL(0, readyQueue.GetTotalBytes(THostIndex{2}));
    }

    Y_UNIT_TEST(ShouldCountTotalBytesForConfirmedWrite)
    {
        TTestReadyQueue readyQueue;
        {
            TInflightInfo inflightInfo(
                &readyQueue,
                MakeDDisks(),
                THostMask::MakeEmpty());
            inflightInfo.OnWritten(
                MakePrimaryHosts(),
                MakePrimaryHosts(),
                MakePrimaryHosts());

            UNIT_ASSERT_VALUES_EQUAL(
                4096,
                readyQueue.GetTotalBytes(THostIndex{0}));
            UNIT_ASSERT_VALUES_EQUAL(
                4096,
                readyQueue.GetTotalBytes(THostIndex{1}));
            UNIT_ASSERT_VALUES_EQUAL(
                4096,
                readyQueue.GetTotalBytes(THostIndex{2}));

            FlushAll(inflightInfo);
            EraseAll(inflightInfo);
            UNIT_ASSERT_VALUES_EQUAL(
                0,
                readyQueue.GetTotalBytes(THostIndex{0}));
            UNIT_ASSERT_VALUES_EQUAL(
                0,
                readyQueue.GetTotalBytes(THostIndex{1}));
            UNIT_ASSERT_VALUES_EQUAL(
                0,
                readyQueue.GetTotalBytes(THostIndex{2}));
        }
        // Destruction must not release the bytes a second time.
        UNIT_ASSERT_VALUES_EQUAL(0, readyQueue.GetTotalBytes(THostIndex{0}));
        UNIT_ASSERT_VALUES_EQUAL(0, readyQueue.GetTotalBytes(THostIndex{1}));
        UNIT_ASSERT_VALUES_EQUAL(0, readyQueue.GetTotalBytes(THostIndex{2}));
    }

    Y_UNIT_TEST(ShouldTrackGetEraseNeeded)
    {
        TTestReadyQueue readyQueue;
        TInflightInfo inflightInfo(
            &readyQueue,
            MakeDDisks(),
            THostMask::MakeEmpty());
        inflightInfo.OnWritten(
            MakePrimaryHosts(),
            MakePrimaryHosts(),
            MakePrimaryHosts());

        // Start and confirm flushes to all 3 hosts.
        FlushAll(inflightInfo);

        // Before any erase, all written hosts need erasing.
        auto eraseNeeded = inflightInfo.GetEraseNeeded();
        UNIT_ASSERT_VALUES_EQUAL("[H0,H1,H2]", eraseNeeded.Print());

        // After requesting erase for host 0, it should no longer be in
        // GetEraseNeeded (it's now in EraseRequested).
        inflightInfo.RequestErase(THostIndex{0});
        eraseNeeded = inflightInfo.GetEraseNeeded();
        UNIT_ASSERT_VALUES_EQUAL("[H1,H2]", eraseNeeded.Print());

        // After confirming erase for host 0, it's in EraseConfirmed and still
        // excluded from GetEraseNeeded.
        inflightInfo.ConfirmErase(THostIndex{0});
        eraseNeeded = inflightInfo.GetEraseNeeded();
        UNIT_ASSERT_VALUES_EQUAL("[H1,H2]", eraseNeeded.Print());

        // After requesting and confirming all remaining hosts, nothing is left.
        inflightInfo.RequestErase(THostIndex{1});
        inflightInfo.RequestErase(THostIndex{2});
        inflightInfo.ConfirmErase(THostIndex{1});
        inflightInfo.ConfirmErase(THostIndex{2});
        UNIT_ASSERT_VALUES_EQUAL(
            TInflightInfo::EState::PBufferErased,
            inflightInfo.GetState());
        eraseNeeded = inflightInfo.GetEraseNeeded();
        UNIT_ASSERT_VALUES_EQUAL("[]", eraseNeeded.Print());
    }

    Y_UNIT_TEST(ShouldReachErasedFromWriteWithoutQuorum)
    {
        TTestReadyQueue readyQueue;
        TInflightInfo inflightInfo(
            &readyQueue,
            MakeDDisks(),
            THostMask::MakeEmpty());

        // The quorum was not reached and the client got an error: H0 holds a
        // copy, H1 and H2 answered with an error.
        inflightInfo.OnWriteWithoutQuorum(
            MakePrimaryHosts(),
            THostMask::MakeOne(THostIndex{0}),
            MakePrimaryHosts());

        UNIT_ASSERT_VALUES_EQUAL(
            TInflightInfo::EState::PBufferDiscarded,
            inflightInfo.GetState());

        // The write was answered with an error, so reads go to DDisk.
        UNIT_ASSERT_VALUES_EQUAL(true, inflightInfo.ReadMask().OnlyDDisk());

        // Only the host that confirmed the write is erased. H1 and H2
        // answered with an error, so their copies are left to the barrier.
        UNIT_ASSERT_VALUES_EQUAL("[H0]", inflightInfo.GetEraseNeeded().Print());

        inflightInfo.RequestErase(THostIndex{0});
        inflightInfo.ConfirmErase(THostIndex{0});
        UNIT_ASSERT_VALUES_EQUAL(
            TInflightInfo::EState::PBufferDiscarded,
            inflightInfo.GetState());
        UNIT_ASSERT_VALUES_EQUAL(
            true,
            inflightInfo.CanBeCoveredByRestoreBarrier());

        inflightInfo.MarkCoveredByRestoreBarrier();
        UNIT_ASSERT_VALUES_EQUAL(
            TInflightInfo::EState::PBufferErased,
            inflightInfo.GetState());
    }

    Y_UNIT_TEST(ShouldReturnEraseNeededAfterEraseFailed)
    {
        TTestReadyQueue readyQueue;
        TInflightInfo inflightInfo(
            &readyQueue,
            MakeDDisks(),
            THostMask::MakeEmpty());
        inflightInfo.OnWritten(
            MakePrimaryHosts(),
            MakePrimaryHosts(),
            MakePrimaryHosts());

        FlushAll(inflightInfo);

        // Request erase for host 0 and then fail it.
        inflightInfo.RequestErase(THostIndex{0});
        auto eraseNeeded = inflightInfo.GetEraseNeeded();
        UNIT_ASSERT_VALUES_EQUAL("[H1,H2]", eraseNeeded.Print());

        // EraseFailed resets EraseRequested for host 0, so GetEraseNeeded
        // should include it again.
        inflightInfo.EraseFailed(THostIndex{0});
        eraseNeeded = inflightInfo.GetEraseNeeded();
        UNIT_ASSERT_VALUES_EQUAL("[H0,H1,H2]", eraseNeeded.Print());

        // Complete the erase so the destructor invariants hold.
        EraseAll(inflightInfo);
    }

    Y_UNIT_TEST(ShouldReturnDDiskReadMaskForPendingWrite)
    {
        TTestReadyQueue readyQueue;
        TInflightInfo inflightInfo(
            &readyQueue,
            MakeDDisks(),
            THostMask::MakeEmpty());

        // In PBufferPendingWrite state, ReadMask should return DDisk with all
        // hosts enabled (Lsn=0 means DDisk read).
        UNIT_ASSERT_VALUES_EQUAL(
            TInflightInfo::EState::PBufferPendingWrite,
            inflightInfo.GetState());

        auto readSource = inflightInfo.ReadMask();
        UNIT_ASSERT_VALUES_EQUAL(true, readSource.OnlyDDisk());
        UNIT_ASSERT_VALUES_EQUAL(false, readSource.Empty());

        // After OnWritten, should switch to PBuffer read with non-zero Lsn.
        inflightInfo.OnWritten(
            MakePrimaryHosts(),
            MakePrimaryHosts(),
            MakePrimaryHosts());
        UNIT_ASSERT_VALUES_EQUAL(
            TInflightInfo::EState::PBufferWritten,
            inflightInfo.GetState());

        readSource = inflightInfo.ReadMask();
        UNIT_ASSERT_VALUES_EQUAL(false, readSource.OnlyDDisk());
        UNIT_ASSERT_VALUES_EQUAL(false, readSource.Empty());
        UNIT_ASSERT_VALUES_EQUAL(
            MakeKey(123).Print(),
            readSource.PBufferKey.Print());
    }

    Y_UNIT_TEST(ShouldReturnEmptyReadMaskForIncompleteWrite)
    {
        TTestReadyQueue readyQueue;
        TInflightInfo inflightInfo(
            &readyQueue,
            MakeDDisks(),
            THostMask::MakeEmpty());
        inflightInfo.RestorePBuffer(THostIndex{0});

        // Incomplete write is invisible to reads until the quorum is reached.
        UNIT_ASSERT_VALUES_EQUAL(
            TInflightInfo::EState::PBufferIncompleteWrite,
            inflightInfo.GetState());

        auto readSource = inflightInfo.ReadMask();
        UNIT_ASSERT_VALUES_EQUAL(true, readSource.Empty());
        UNIT_ASSERT_VALUES_EQUAL(true, readSource.OnlyDDisk());

        // Once the quorum is restored, reads go to the confirmed PBuffers.
        inflightInfo.RestorePBuffer(THostIndex{1});
        inflightInfo.RestorePBuffer(THostIndex{2});
        UNIT_ASSERT_VALUES_EQUAL(
            TInflightInfo::EState::PBufferWritten,
            inflightInfo.GetState());

        readSource = inflightInfo.ReadMask();
        UNIT_ASSERT_VALUES_EQUAL(false, readSource.Empty());
        UNIT_ASSERT_VALUES_EQUAL(false, readSource.OnlyDDisk());
        UNIT_ASSERT_VALUES_EQUAL(
            MakeKey(123).Print(),
            readSource.PBufferKey.Print());
    }

    Y_UNIT_TEST(ShouldReadFromDDiskAfterFlushed)
    {
        TTestReadyQueue readyQueue;
        TInflightInfo inflightInfo(
            &readyQueue,
            MakeDDisks(),
            THostMask::MakeEmpty());
        inflightInfo.OnWritten(
            MakePrimaryHosts(),
            MakePrimaryHosts(),
            MakePrimaryHosts());

        FlushAll(inflightInfo);

        UNIT_ASSERT_VALUES_EQUAL(
            TInflightInfo::EState::PBufferFlushed,
            inflightInfo.GetState());

        // Once flushed the data is read from DDisk (Lsn=0).
        auto readSource = inflightInfo.ReadMask();
        UNIT_ASSERT_VALUES_EQUAL(true, readSource.OnlyDDisk());
        UNIT_ASSERT_VALUES_EQUAL(false, readSource.Empty());

        // Drain erases so the destructor invariants hold.
        EraseAll(inflightInfo);
    }

    Y_UNIT_TEST(ShouldQuorumReadyFutureForPendingWrite)
    {
        TTestReadyQueue readyQueue;
        TInflightInfo inflightInfo(
            &readyQueue,
            MakeDDisks(),
            THostMask::MakeEmpty());

        auto future = inflightInfo.GetQuorumReadyFuture();
        UNIT_ASSERT_VALUES_EQUAL(false, future.IsReady());

        // OnWritten transitions to Written directly and does not go through the
        // quorum-ready promise (that path is only for PBufferIncompleteWrite).
        inflightInfo.OnWritten(
            MakePrimaryHosts(),
            MakePrimaryHosts(),
            MakePrimaryHosts());
        UNIT_ASSERT_VALUES_EQUAL(false, future.IsReady());
    }

    Y_UNIT_TEST(ShouldQuorumReadyFutureForIncompleteWrite)
    {
        TTestReadyQueue readyQueue;
        TInflightInfo inflightInfo(
            &readyQueue,
            MakeDDisks(),
            THostMask::MakeEmpty());

        inflightInfo.RestorePBuffer(THostIndex{0});
        auto future = inflightInfo.GetQuorumReadyFuture();
        UNIT_ASSERT_VALUES_EQUAL(false, future.IsReady());

        inflightInfo.RestorePBuffer(THostIndex{1});
        UNIT_ASSERT_VALUES_EQUAL(false, future.IsReady());

        // Reaching quorum (3 hosts) should trigger the future.
        inflightInfo.RestorePBuffer(THostIndex{2});
        UNIT_ASSERT_VALUES_EQUAL(true, future.IsReady());
    }

    Y_UNIT_TEST(ShouldCountTotalBytesForPendingWrite)
    {
        TTestReadyQueue readyQueue;
        {
            TInflightInfo inflightInfo(
                &readyQueue,
                MakeDDisks(),
                THostMask::MakeEmpty());

            // Pending write should not account any bytes.
            UNIT_ASSERT_VALUES_EQUAL(
                0,
                readyQueue.GetTotalBytes(THostIndex{0}));
            UNIT_ASSERT_VALUES_EQUAL(
                0,
                readyQueue.GetTotalBytes(THostIndex{1}));
            UNIT_ASSERT_VALUES_EQUAL(
                0,
                readyQueue.GetTotalBytes(THostIndex{2}));

            // After OnWritten, bytes should be accounted on written hosts.
            inflightInfo.OnWritten(
                MakePrimaryHosts(),
                MakePrimaryHosts(),
                MakePrimaryHosts());
            UNIT_ASSERT_VALUES_EQUAL(
                4096,
                readyQueue.GetTotalBytes(THostIndex{0}));
            UNIT_ASSERT_VALUES_EQUAL(
                4096,
                readyQueue.GetTotalBytes(THostIndex{1}));
            UNIT_ASSERT_VALUES_EQUAL(
                4096,
                readyQueue.GetTotalBytes(THostIndex{2}));

            FlushAll(inflightInfo);
            EraseAll(inflightInfo);
            UNIT_ASSERT_VALUES_EQUAL(
                0,
                readyQueue.GetTotalBytes(THostIndex{0}));
            UNIT_ASSERT_VALUES_EQUAL(
                0,
                readyQueue.GetTotalBytes(THostIndex{1}));
            UNIT_ASSERT_VALUES_EQUAL(
                0,
                readyQueue.GetTotalBytes(THostIndex{2}));
        }
        // Destruction must not release the bytes a second time.
        UNIT_ASSERT_VALUES_EQUAL(0, readyQueue.GetTotalBytes(THostIndex{0}));
        UNIT_ASSERT_VALUES_EQUAL(0, readyQueue.GetTotalBytes(THostIndex{1}));
        UNIT_ASSERT_VALUES_EQUAL(0, readyQueue.GetTotalBytes(THostIndex{2}));
    }

    Y_UNIT_TEST(ShouldCountLockedBytesOfBelatedCopy)
    {
        TTestReadyQueue readyQueue;
        TInflightInfo inflightInfo(
            &readyQueue,
            MakeDDisks(),
            THostMask::MakeEmpty());

        // H3 was asked to write too, but the quorum was reached without it.
        inflightInfo.OnWritten(
            THostMask::MakeAll(4),
            MakePrimaryHosts(),
            MakePrimaryHosts());

        // Locked bytes follow the requested hosts, H3 included.
        inflightInfo.LockPBuffer();
        for (const auto host: THostMask::MakeAll(4)) {
            UNIT_ASSERT_VALUES_EQUAL(4096, readyQueue.GetLockedBytes(host));
        }

        // H3 answers under the lock: nothing changes for the counter.
        inflightInfo.OnBelatedWrite(
            THostMask::MakeMask({THostIndex{3}}),
            THostMask::MakeMask({THostIndex{3}}));
        UNIT_ASSERT_VALUES_EQUAL(
            4096,
            readyQueue.GetLockedBytes(THostIndex{3}));

        inflightInfo.UnlockPBuffer();
        for (const auto host: THostMask::MakeAll(4)) {
            UNIT_ASSERT_VALUES_EQUAL(0, readyQueue.GetLockedBytes(host));
        }
    }

    Y_UNIT_TEST(ShouldNotAdvanceToErasedWhileLocked)
    {
        TTestReadyQueue readyQueue;
        TInflightInfo inflightInfo(
            &readyQueue,
            MakeDDisks(),
            THostMask::MakeEmpty());
        inflightInfo.OnWritten(
            MakePrimaryHosts(),
            MakePrimaryHosts(),
            MakePrimaryHosts());

        inflightInfo.LockPBuffer();
        FlushAll(inflightInfo);
        UNIT_ASSERT_VALUES_EQUAL(
            TInflightInfo::EState::PBufferFlushed,
            inflightInfo.GetState());

        // Every written host is disabled. The read still holds the copies,
        // and a disabled host is not treated as erased.
        const auto mask = MakePrimaryHosts();
        inflightInfo.UpdateHosts(THostMask::MakeEmpty(), mask, mask);
        UNIT_ASSERT_VALUES_EQUAL(
            TInflightInfo::EState::PBufferFlushed,
            inflightInfo.GetState());

        inflightInfo.UnlockPBuffer();
        UNIT_ASSERT_VALUES_EQUAL(
            TInflightInfo::EState::PBufferFlushed,
            inflightInfo.GetState());
        UNIT_ASSERT_VALUES_EQUAL(
            true,
            inflightInfo.CanBeCoveredByRestoreBarrier());
    }

    Y_UNIT_TEST(ShouldTrackLockedBytes)
    {
        TTestReadyQueue readyQueue;
        TInflightInfo inflightInfo(
            &readyQueue,
            MakeDDisks(),
            THostMask::MakeEmpty());
        inflightInfo.OnWritten(
            MakePrimaryHosts(),
            MakePrimaryHosts(),
            MakePrimaryHosts());
        FlushAll(inflightInfo);
        UNIT_ASSERT_VALUES_EQUAL(
            true,
            readyQueue.ReadyToErase.contains(MakeKey(123)));

        // Locking accounts locked bytes on all confirmed hosts and unregisters
        // the pBufferKey from the erase queue.
        inflightInfo.LockPBuffer();
        UNIT_ASSERT_VALUES_EQUAL(
            false,
            readyQueue.ReadyToErase.contains(MakeKey(123)));
        UNIT_ASSERT_VALUES_EQUAL(
            4096,
            readyQueue.GetLockedBytes(THostIndex{0}));
        UNIT_ASSERT_VALUES_EQUAL(
            4096,
            readyQueue.GetLockedBytes(THostIndex{1}));
        UNIT_ASSERT_VALUES_EQUAL(
            4096,
            readyQueue.GetLockedBytes(THostIndex{2}));

        // Nested lock does not double-count.
        inflightInfo.LockPBuffer();
        UNIT_ASSERT_VALUES_EQUAL(
            4096,
            readyQueue.GetLockedBytes(THostIndex{0}));

        // First unlock keeps the lock (count still > 0).
        inflightInfo.UnlockPBuffer();
        UNIT_ASSERT_VALUES_EQUAL(
            4096,
            readyQueue.GetLockedBytes(THostIndex{0}));
        UNIT_ASSERT_VALUES_EQUAL(
            false,
            readyQueue.ReadyToFlush.contains(MakeKey(123)));

        // Final unlock releases the locked bytes and re-registers the erase.
        inflightInfo.UnlockPBuffer();
        UNIT_ASSERT_VALUES_EQUAL(0, readyQueue.GetLockedBytes(THostIndex{0}));
        UNIT_ASSERT_VALUES_EQUAL(0, readyQueue.GetLockedBytes(THostIndex{1}));
        UNIT_ASSERT_VALUES_EQUAL(0, readyQueue.GetLockedBytes(THostIndex{2}));
        UNIT_ASSERT_VALUES_EQUAL(
            true,
            readyQueue.ReadyToErase.contains(MakeKey(123)));
    }

    Y_UNIT_TEST(ShouldRegisterEraseAfterUnlockInFlushedState)
    {
        TTestReadyQueue readyQueue;
        TInflightInfo inflightInfo(
            &readyQueue,
            MakeDDisks(),
            THostMask::MakeEmpty());
        inflightInfo.OnWritten(
            MakePrimaryHosts(),
            MakePrimaryHosts(),
            MakePrimaryHosts());

        // Lock before flushing completes.
        Y_UNUSED(inflightInfo.RequestFlush(THostIndex{0}));
        Y_UNUSED(inflightInfo.RequestFlush(THostIndex{1}));
        Y_UNUSED(inflightInfo.RequestFlush(THostIndex{2}));
        inflightInfo.LockPBuffer();

        inflightInfo.ConfirmFlush(THostIndex{0});
        inflightInfo.ConfirmFlush(THostIndex{1});
        inflightInfo.ConfirmFlush(THostIndex{2});

        // Flush completed but erase must not be registered while locked.
        UNIT_ASSERT_VALUES_EQUAL(
            TInflightInfo::EState::PBufferFlushed,
            inflightInfo.GetState());
        UNIT_ASSERT_VALUES_EQUAL(
            false,
            readyQueue.ReadyToErase.contains(MakeKey(123)));

        // Unlocking in the flushed state registers the erase.
        inflightInfo.UnlockPBuffer();
        UNIT_ASSERT_VALUES_EQUAL(
            true,
            readyQueue.ReadyToErase.contains(MakeKey(123)));

        EraseAll(inflightInfo);
    }

    // Removing an already-disabled host must not touch the byte counters and,
    // for a written inflight, must not change the state.
    Y_UNIT_TEST(ShouldUpdateHostsRemoveDisabledInWrittenState)
    {
        TTestReadyQueue readyQueue;
        TInflightInfo inflightInfo(
            &readyQueue,
            MakeDDisks(),
            THostMask::MakeEmpty());
        inflightInfo.OnWritten(
            MakePrimaryHosts(),
            MakePrimaryHosts(),
            MakePrimaryHosts());

        UNIT_ASSERT_VALUES_EQUAL(4096, readyQueue.GetTotalBytes(THostIndex{2}));

        // Remove host 2. It must also be reported as disabled.
        auto removed = THostMask::MakeMask({THostIndex{2}});
        auto disabled = THostMask::MakeMask({THostIndex{2}});
        inflightInfo.UpdateHosts(THostMask::MakeEmpty(), removed, disabled);

        // State stays PBufferWritten; per-host byte accounting is unchanged.
        UNIT_ASSERT_VALUES_EQUAL(
            TInflightInfo::EState::PBufferWritten,
            inflightInfo.GetState());
        UNIT_ASSERT_VALUES_EQUAL(4096, readyQueue.GetTotalBytes(THostIndex{0}));
        UNIT_ASSERT_VALUES_EQUAL(4096, readyQueue.GetTotalBytes(THostIndex{1}));
        UNIT_ASSERT_VALUES_EQUAL(4096, readyQueue.GetTotalBytes(THostIndex{2}));
    }

    // In the flushing state, disabling the not-yet-confirmed host drops it from
    // the effective DDisk set. The remaining confirmed hosts already form a
    // quorum, so the flush completes and the erase gets registered.
    Y_UNIT_TEST(ShouldUpdateHostsCompleteFlushWhenDisablingPendingHost)
    {
        TTestReadyQueue readyQueue;
        // 4 desired DDisks so that after disabling one, 3 remain (== quorum).
        TInflightInfo inflightInfo(
            &readyQueue,
            MakeDDisks(4),
            THostMask::MakeEmpty());
        inflightInfo.OnWritten(
            MakePrimaryHosts(4),
            MakePrimaryHosts(4),
            MakePrimaryHosts(4));

        Y_UNUSED(inflightInfo.RequestFlush(THostIndex{0}));
        Y_UNUSED(inflightInfo.RequestFlush(THostIndex{1}));
        Y_UNUSED(inflightInfo.RequestFlush(THostIndex{2}));
        Y_UNUSED(inflightInfo.RequestFlush(THostIndex{3}));

        // Confirm a quorum (hosts 0, 1, 2) but not host 3.
        inflightInfo.ConfirmFlush(THostIndex{0});
        inflightInfo.ConfirmFlush(THostIndex{1});
        inflightInfo.ConfirmFlush(THostIndex{2});
        UNIT_ASSERT_VALUES_EQUAL(
            TInflightInfo::EState::PBufferFlushing,
            inflightInfo.GetState());
        UNIT_ASSERT_VALUES_EQUAL(
            false,
            readyQueue.ReadyToErase.contains(MakeKey(123)));

        // Disable + remove host 3. Now DesiredDDisks\Disabled == FlushConfirmed
        // and the quorum holds, so the flush completes.
        auto mask = THostMask::MakeMask({THostIndex{3}});
        inflightInfo.UpdateHosts(THostMask::MakeEmpty(), mask, mask);

        UNIT_ASSERT_VALUES_EQUAL(
            TInflightInfo::EState::PBufferFlushed,
            inflightInfo.GetState());
        UNIT_ASSERT_VALUES_EQUAL(
            true,
            readyQueue.ReadyToErase.contains(MakeKey(123)));

        // Erase all still-written hosts (host 3 excluded via Disabled). The
        // copy on host 3 is left to the restore barrier.
        inflightInfo.RequestErase(THostIndex{0});
        inflightInfo.RequestErase(THostIndex{1});
        inflightInfo.RequestErase(THostIndex{2});
        inflightInfo.ConfirmErase(THostIndex{0});
        inflightInfo.ConfirmErase(THostIndex{1});
        inflightInfo.ConfirmErase(THostIndex{2});
        UNIT_ASSERT_VALUES_EQUAL(
            TInflightInfo::EState::PBufferFlushed,
            inflightInfo.GetState());
        UNIT_ASSERT_VALUES_EQUAL(
            true,
            inflightInfo.CanBeCoveredByRestoreBarrier());

        inflightInfo.MarkCoveredByRestoreBarrier();
        UNIT_ASSERT_VALUES_EQUAL(
            TInflightInfo::EState::PBufferErased,
            inflightInfo.GetState());
    }

    Y_UNIT_TEST(ShouldRemoveEnabledDDiskWhileFlushing)
    {
        TTestReadyQueue readyQueue;
        TInflightInfo inflightInfo(
            &readyQueue,
            MakeDDisks(4),
            THostMask::MakeEmpty());
        inflightInfo.OnWritten(
            MakePrimaryHosts(4),
            MakePrimaryHosts(4),
            MakePrimaryHosts(4));

        for (THostIndex host: MakeDDisks(4)) {
            Y_UNUSED(inflightInfo.RequestFlush(host));
        }

        inflightInfo.ConfirmFlush(THostIndex{0});
        inflightInfo.ConfirmFlush(THostIndex{1});
        inflightInfo.ConfirmFlush(THostIndex{3});

        const auto removed = THostMask::MakeMask({THostIndex{3}});
        inflightInfo.UpdateHosts(
            THostMask::MakeEmpty(),
            removed,
            THostMask::MakeEmpty());

        UNIT_ASSERT_VALUES_EQUAL(
            TInflightInfo::EState::PBufferFlushing,
            inflightInfo.GetState());

        // A late response from the removed DDisk no longer belongs to this
        // inflight flush.
        inflightInfo.ConfirmFlush(THostIndex{3});
        inflightInfo.FlushFailed(THostIndex{3});

        inflightInfo.ConfirmFlush(THostIndex{2});
        UNIT_ASSERT_VALUES_EQUAL(
            TInflightInfo::EState::PBufferFlushed,
            inflightInfo.GetState());
        UNIT_ASSERT_VALUES_EQUAL(
            "[H0,H1,H2]",
            readyQueue.GetFlushCompletedMask(MakeKey(123)));

        // Demoting the DDisk does not disable its PBuffer. It must still be
        // erased together with the other PBuffer copies.
        for (THostIndex host: MakePrimaryHosts(4)) {
            inflightInfo.RequestErase(host);
            inflightInfo.ConfirmErase(host);
        }
        UNIT_ASSERT_VALUES_EQUAL(
            TInflightInfo::EState::PBufferErased,
            inflightInfo.GetState());
        UNIT_ASSERT_VALUES_EQUAL(0, readyQueue.GetTotalBytes(THostIndex{3}));
    }

    Y_UNIT_TEST(ShouldCompleteFlushWhenConfirmedHostIsDisabled)
    {
        TTestReadyQueue readyQueue;
        TInflightInfo inflightInfo(
            &readyQueue,
            MakeDDisks(4),
            THostMask::MakeEmpty());
        inflightInfo.OnWritten(
            MakePrimaryHosts(4),
            MakePrimaryHosts(4),
            MakePrimaryHosts(4));

        for (THostIndex host: MakeDDisks(4)) {
            Y_UNUSED(inflightInfo.RequestFlush(host));
        }

        // Confirm three hosts, then disable one of the confirmed hosts.
        inflightInfo.ConfirmFlush(THostIndex{0});
        inflightInfo.ConfirmFlush(THostIndex{1});
        inflightInfo.ConfirmFlush(THostIndex{2});

        const auto disabled = THostMask::MakeMask({THostIndex{2}});
        inflightInfo.UpdateHosts(THostMask::MakeEmpty(), disabled, disabled);

        UNIT_ASSERT_VALUES_EQUAL(
            TInflightInfo::EState::PBufferFlushing,
            inflightInfo.GetState());

        // The remaining enabled desired hosts are 0, 1 and 3.
        inflightInfo.ConfirmFlush(THostIndex{3});

        UNIT_ASSERT_VALUES_EQUAL(
            TInflightInfo::EState::PBufferFlushed,
            inflightInfo.GetState());
    }

    Y_UNIT_TEST(ShouldKeepFlushedStateWhenDisabledHostIsEnabledAgain)
    {
        TTestReadyQueue readyQueue;
        TInflightInfo inflightInfo(
            &readyQueue,
            MakeDDisks(4),
            THostMask::MakeEmpty());
        inflightInfo.OnWritten(
            MakePrimaryHosts(4),
            MakePrimaryHosts(4),
            MakePrimaryHosts(4));

        for (THostIndex host: MakeDDisks(4)) {
            Y_UNUSED(inflightInfo.RequestFlush(host));
        }

        inflightInfo.ConfirmFlush(THostIndex{0});
        inflightInfo.ConfirmFlush(THostIndex{1});
        inflightInfo.ConfirmFlush(THostIndex{2});

        const auto disabled = THostMask::MakeMask({THostIndex{3}});
        inflightInfo.UpdateHosts(THostMask::MakeEmpty(), disabled, disabled);
        UNIT_ASSERT_VALUES_EQUAL(
            TInflightInfo::EState::PBufferFlushed,
            inflightInfo.GetState());

        // The PBuffer is already flushed. Re-enabling the host must not make
        // the old PBuffer flush again or invalidate its completed state.
        inflightInfo.UpdateHosts(
            THostMask::MakeEmpty(),
            THostMask::MakeEmpty(),
            THostMask::MakeEmpty());

        UNIT_ASSERT_VALUES_EQUAL(
            TInflightInfo::EState::PBufferFlushed,
            inflightInfo.GetState());
    }

    // Disabling the last non-erased host leaves the record flushed: its copy
    // is covered by the restore barrier, not forgotten on the erase path.
    Y_UNIT_TEST(ShouldWaitForRestoreBarrierWhenDisablingPendingHost)
    {
        TTestReadyQueue readyQueue;
        TInflightInfo inflightInfo(
            &readyQueue,
            MakeDDisks(),
            THostMask::MakeEmpty());
        inflightInfo.OnWritten(
            MakePrimaryHosts(),
            MakePrimaryHosts(),
            MakePrimaryHosts());

        FlushAll(inflightInfo);

        // Erase and confirm hosts 0 and 1 only.
        inflightInfo.RequestErase(THostIndex{0});
        inflightInfo.RequestErase(THostIndex{1});
        inflightInfo.ConfirmErase(THostIndex{0});
        inflightInfo.ConfirmErase(THostIndex{1});
        UNIT_ASSERT_VALUES_EQUAL(
            TInflightInfo::EState::PBufferFlushed,
            inflightInfo.GetState());

        // Disable + remove host 2. Its copy is left to the restore barrier:
        // nothing more to erase, but the record cannot leave on its own.
        auto mask = THostMask::MakeMask({THostIndex{2}});
        inflightInfo.UpdateHosts(THostMask::MakeEmpty(), mask, mask);

        UNIT_ASSERT_VALUES_EQUAL(
            TInflightInfo::EState::PBufferFlushed,
            inflightInfo.GetState());
        UNIT_ASSERT_VALUES_EQUAL("[]", inflightInfo.GetEraseNeeded().Print());
        UNIT_ASSERT_VALUES_EQUAL(
            true,
            inflightInfo.CanBeCoveredByRestoreBarrier());

        inflightInfo.MarkCoveredByRestoreBarrier();
        UNIT_ASSERT_VALUES_EQUAL(
            TInflightInfo::EState::PBufferErased,
            inflightInfo.GetState());
    }

    Y_UNIT_TEST(ShouldEraseHostEnabledAgain)
    {
        TTestReadyQueue readyQueue;
        TInflightInfo inflightInfo(
            &readyQueue,
            MakeDDisks(),
            THostMask::MakeEmpty());
        inflightInfo.OnWritten(
            MakePrimaryHosts(),
            MakePrimaryHosts(),
            MakePrimaryHosts());
        FlushAll(inflightInfo);

        // Host 2 is disabled before the erase: only hosts 0 and 1 are erased.
        const auto disabled = THostMask::MakeMask({THostIndex{2}});
        inflightInfo.UpdateHosts(
            THostMask::MakeEmpty(),
            THostMask::MakeEmpty(),
            disabled);
        UNIT_ASSERT_VALUES_EQUAL(
            "[H0,H1]",
            inflightInfo.GetEraseNeeded().Print());
        inflightInfo.RequestErase(THostIndex{0});
        inflightInfo.RequestErase(THostIndex{1});
        inflightInfo.ConfirmErase(THostIndex{0});
        inflightInfo.ConfirmErase(THostIndex{1});
        UNIT_ASSERT_VALUES_EQUAL(
            true,
            inflightInfo.CanBeCoveredByRestoreBarrier());

        // Host 2 is enabled again before the restore barrier is persisted: its
        // copy is erased by address after all.
        inflightInfo.UpdateHosts(
            THostMask::MakeEmpty(),
            THostMask::MakeEmpty(),
            THostMask::MakeEmpty());
        UNIT_ASSERT_VALUES_EQUAL(
            false,
            inflightInfo.CanBeCoveredByRestoreBarrier());
        UNIT_ASSERT_VALUES_EQUAL("[H2]", inflightInfo.GetEraseNeeded().Print());
        UNIT_ASSERT_VALUES_EQUAL(
            true,
            readyQueue.ReadyToErase.contains(MakeKey(123)));

        inflightInfo.RequestErase(THostIndex{2});
        inflightInfo.ConfirmErase(THostIndex{2});
        UNIT_ASSERT_VALUES_EQUAL(
            TInflightInfo::EState::PBufferErased,
            inflightInfo.GetState());
    }

    // A locked record is being read from its PBuffers, so disabling every
    // host it was written to must not hand it to the restore barrier before the
    // read is over.
    Y_UNIT_TEST(ShouldNotWaitForRestoreBarrierWhileLocked)
    {
        TTestReadyQueue readyQueue;
        TInflightInfo inflightInfo(
            &readyQueue,
            MakeDDisks(),
            THostMask::MakeEmpty());
        inflightInfo.OnWritten(
            MakePrimaryHosts(),
            MakePrimaryHosts(),
            MakePrimaryHosts());

        inflightInfo.LockPBuffer();
        FlushAll(inflightInfo);
        UNIT_ASSERT_VALUES_EQUAL(
            TInflightInfo::EState::PBufferFlushed,
            inflightInfo.GetState());

        // Every written host is disabled: nothing is left to erase by
        // address, but the read still holds the copies.
        const auto mask = MakePrimaryHosts();
        inflightInfo.UpdateHosts(THostMask::MakeEmpty(), mask, mask);
        UNIT_ASSERT_VALUES_EQUAL(
            false,
            inflightInfo.CanBeCoveredByRestoreBarrier());

        // The read is over: the record is handed to the restore barrier.
        inflightInfo.UnlockPBuffer();
        UNIT_ASSERT_VALUES_EQUAL(
            TInflightInfo::EState::PBufferFlushed,
            inflightInfo.GetState());
        UNIT_ASSERT_VALUES_EQUAL(
            true,
            inflightInfo.CanBeCoveredByRestoreBarrier());

        inflightInfo.MarkCoveredByRestoreBarrier();
        UNIT_ASSERT_VALUES_EQUAL(
            TInflightInfo::EState::PBufferErased,
            inflightInfo.GetState());
    }

    // Adding a new desired DDisk while flushing must re-register the pBufferKey
    // for flushing so the new host gets its copy.
    Y_UNIT_TEST(ShouldUpdateHostsRegisterFlushWhenAddingDesired)
    {
        TTestReadyQueue readyQueue;
        TInflightInfo inflightInfo(
            &readyQueue,
            MakeDDisks(),
            THostMask::MakeEmpty());
        inflightInfo.OnWritten(
            MakePrimaryHosts(),
            MakePrimaryHosts(),
            MakePrimaryHosts());

        Y_UNUSED(inflightInfo.RequestFlush(THostIndex{0}));
        Y_UNUSED(inflightInfo.RequestFlush(THostIndex{1}));
        Y_UNUSED(inflightInfo.RequestFlush(THostIndex{2}));
        inflightInfo.ConfirmFlush(THostIndex{0});
        inflightInfo.ConfirmFlush(THostIndex{1});
        inflightInfo.ConfirmFlush(THostIndex{2});

        // Flushed to the quorum, erase registered.
        UNIT_ASSERT_VALUES_EQUAL(
            TInflightInfo::EState::PBufferFlushed,
            inflightInfo.GetState());

        EraseAll(inflightInfo);
    }

    // Locking a still-written (not yet flushed) inflight must only remove it
    // from the erase queue. Its flush registration has to survive so the buffer
    // can still be flushed while a read holds the lock.
    Y_UNIT_TEST(ShouldKeepFlushRegistrationWhenLockingWrittenState)
    {
        TTestReadyQueue readyQueue;
        TInflightInfo inflightInfo(
            &readyQueue,
            MakeDDisks(),
            THostMask::MakeEmpty());
        inflightInfo.OnWritten(
            MakePrimaryHosts(),
            MakePrimaryHosts(),
            MakePrimaryHosts());
        UNIT_ASSERT_VALUES_EQUAL(
            true,
            readyQueue.ReadyToFlush.contains(MakeKey(123)));

        // Locking in the written state accounts locked bytes and keeps the
        // pBufferKey in the flush queue (only the erase queue is touched).
        inflightInfo.LockPBuffer();
        UNIT_ASSERT_VALUES_EQUAL(
            true,
            readyQueue.ReadyToFlush.contains(MakeKey(123)));
        UNIT_ASSERT_VALUES_EQUAL(
            false,
            readyQueue.ReadyToErase.contains(MakeKey(123)));
        UNIT_ASSERT_VALUES_EQUAL(
            4096,
            readyQueue.GetLockedBytes(THostIndex{0}));

        // Unlocking in the written state must not register an erase: erase is
        // only registered once the buffer is flushed.
        inflightInfo.UnlockPBuffer();
        UNIT_ASSERT_VALUES_EQUAL(
            true,
            readyQueue.ReadyToFlush.contains(MakeKey(123)));
        UNIT_ASSERT_VALUES_EQUAL(
            false,
            readyQueue.ReadyToErase.contains(MakeKey(123)));
        UNIT_ASSERT_VALUES_EQUAL(0, readyQueue.GetLockedBytes(THostIndex{0}));

        // Finish flush + erase so the destructor invariants hold.
        FlushAll(inflightInfo);
        EraseAll(inflightInfo);
    }

    // Detach() drops the ready-queue back-reference. A detached inflight must
    // destruct cleanly even while it is still locked: the destructor short
    // circuits on the null ReadyQueue instead of asserting on the lock count.
    Y_UNIT_TEST(ShouldDestructLockedInflightAfterDetach)
    {
        TTestReadyQueue readyQueue;
        {
            TInflightInfo inflightInfo(
                &readyQueue,
                MakeDDisks(),
                THostMask::MakeEmpty());
            inflightInfo.OnWritten(
                MakePrimaryHosts(),
                MakePrimaryHosts(),
                MakePrimaryHosts());
            FlushAll(inflightInfo);

            // Hold a lock, then detach. The destructor must not abort on the
            // outstanding lock because ReadyQueue is now null.
            inflightInfo.LockPBuffer();
            inflightInfo.Detach();
        }

        // Detach happens before the counters are released, so they stay put.
        UNIT_ASSERT_VALUES_EQUAL(4096, readyQueue.GetTotalBytes(THostIndex{0}));
        UNIT_ASSERT_VALUES_EQUAL(
            4096,
            readyQueue.GetLockedBytes(THostIndex{0}));
    }

    // The move constructor transfers ownership of the ready-queue
    // back-reference and resets the source. The moved-from object must destruct
    // without touching the ready queue, so the accounted bytes are released
    // only once.
    Y_UNIT_TEST(ShouldReleaseBytesOnceAfterMove)
    {
        TTestReadyQueue readyQueue;
        {
            TInflightInfo source(
                &readyQueue,
                MakeDDisks(),
                THostMask::MakeEmpty());
            source.OnWritten(
                MakePrimaryHosts(),
                MakePrimaryHosts(),
                MakePrimaryHosts());
            UNIT_ASSERT_VALUES_EQUAL(
                4096,
                readyQueue.GetTotalBytes(THostIndex{0}));

            // Move ownership. The destination keeps the accounting; the source
            // is left inert and must not double-release on destruction.
            TInflightInfo destination(std::move(source));
            UNIT_ASSERT_VALUES_EQUAL(
                4096,
                readyQueue.GetTotalBytes(THostIndex{0}));

            FlushAll(destination);
            EraseAll(destination);
        }

        // Both objects are destroyed: the source released nothing, the
        // destination released everything exactly once (no underflow).
        UNIT_ASSERT_VALUES_EQUAL(0, readyQueue.GetTotalBytes(THostIndex{0}));
        UNIT_ASSERT_VALUES_EQUAL(0, readyQueue.GetTotalBytes(THostIndex{1}));
        UNIT_ASSERT_VALUES_EQUAL(0, readyQueue.GetTotalBytes(THostIndex{2}));
    }

    // Once a write is flushed to the DDisk quorum, the ready queue must be
    // notified via FlushCompleted with the mask of DDisks that confirmed the
    // flush (here all three hosts).
    Y_UNIT_TEST(ShouldNotifyFlushCompletedWhenFlushed)
    {
        TTestReadyQueue readyQueue;
        TInflightInfo inflightInfo(
            &readyQueue,
            MakeDDisks(),
            THostMask::MakeEmpty());
        inflightInfo.OnWritten(
            MakePrimaryHosts(),
            MakePrimaryHosts(),
            MakePrimaryHosts());

        // No notification before the flush completes.
        UNIT_ASSERT_VALUES_EQUAL(
            false,
            readyQueue.HasFlushCompleted(MakeKey(123)));

        FlushAll(inflightInfo);

        // After the flush reaches the quorum FlushCompleted fires with the full
        // set of confirmed DDisks.
        UNIT_ASSERT_VALUES_EQUAL(
            true,
            readyQueue.HasFlushCompleted(MakeKey(123)));
        UNIT_ASSERT_VALUES_EQUAL(
            "[H0,H1,H2]",
            readyQueue.GetFlushCompletedMask(MakeKey(123)));

        EraseAll(inflightInfo);
    }

    // When a host is disabled/removed before it confirms the flush, the
    // remaining hosts still form a quorum. FlushCompleted must report only the
    // hosts that actually confirmed (the disabled one is excluded), so the
    // dirty map can mark that DDisk as having missed the range.
    Y_UNIT_TEST(ShouldReportPartialDDiskMaskInFlushCompleted)
    {
        TTestReadyQueue readyQueue;
        // 4 desired DDisks so that after disabling one, 3 remain (== quorum).
        TInflightInfo inflightInfo(
            &readyQueue,
            MakeDDisks(4),
            THostMask::MakeEmpty());
        inflightInfo.OnWritten(
            MakePrimaryHosts(4),
            MakePrimaryHosts(4),
            MakePrimaryHosts(4));

        Y_UNUSED(inflightInfo.RequestFlush(THostIndex{0}));
        Y_UNUSED(inflightInfo.RequestFlush(THostIndex{1}));
        Y_UNUSED(inflightInfo.RequestFlush(THostIndex{2}));
        Y_UNUSED(inflightInfo.RequestFlush(THostIndex{3}));

        // Confirm a quorum (hosts 0, 1, 2) but not host 3.
        inflightInfo.ConfirmFlush(THostIndex{0});
        inflightInfo.ConfirmFlush(THostIndex{1});
        inflightInfo.ConfirmFlush(THostIndex{2});
        UNIT_ASSERT_VALUES_EQUAL(
            false,
            readyQueue.HasFlushCompleted(MakeKey(123)));

        // Disable + remove host 3. The quorum holds, the flush completes and
        // FlushCompleted reports only the confirmed hosts.
        auto mask = THostMask::MakeMask({THostIndex{3}});
        inflightInfo.UpdateHosts(THostMask::MakeEmpty(), mask, mask);

        UNIT_ASSERT_VALUES_EQUAL(
            TInflightInfo::EState::PBufferFlushed,
            inflightInfo.GetState());
        UNIT_ASSERT_VALUES_EQUAL(
            true,
            readyQueue.HasFlushCompleted(MakeKey(123)));
        UNIT_ASSERT_VALUES_EQUAL(
            "[H0,H1,H2]",
            readyQueue.GetFlushCompletedMask(MakeKey(123)));

        // Erase all still-written hosts (host 3 excluded via Disabled). The
        // copy on host 3 is left to the restore barrier.
        inflightInfo.RequestErase(THostIndex{0});
        inflightInfo.RequestErase(THostIndex{1});
        inflightInfo.RequestErase(THostIndex{2});
        inflightInfo.ConfirmErase(THostIndex{0});
        inflightInfo.ConfirmErase(THostIndex{1});
        inflightInfo.ConfirmErase(THostIndex{2});
        UNIT_ASSERT_VALUES_EQUAL(
            TInflightInfo::EState::PBufferFlushed,
            inflightInfo.GetState());
        UNIT_ASSERT_VALUES_EQUAL(
            true,
            inflightInfo.CanBeCoveredByRestoreBarrier());

        inflightInfo.MarkCoveredByRestoreBarrier();
        UNIT_ASSERT_VALUES_EQUAL(
            TInflightInfo::EState::PBufferErased,
            inflightInfo.GetState());
    }

    Y_UNIT_TEST(ShouldNotifyInflightFlushFinishedWhenHostDisabled)
    {
        TTestReadyQueue readyQueue;
        TInflightInfo inflightInfo(
            &readyQueue,
            MakeDDisks(4),
            THostMask::MakeEmpty());
        inflightInfo.OnWritten(
            MakePrimaryHosts(4),
            MakePrimaryHosts(4),
            MakePrimaryHosts(4));

        for (THostIndex host: MakeDDisks(4)) {
            Y_UNUSED(inflightInfo.RequestFlush(host));
        }

        inflightInfo.ConfirmFlush(THostIndex{0});
        inflightInfo.ConfirmFlush(THostIndex{1});

        const auto disabled = THostMask::MakeMask({THostIndex{2}});
        inflightInfo.UpdateHosts(THostMask::MakeEmpty(), disabled, disabled);

        UNIT_ASSERT_VALUES_EQUAL(
            3u,
            readyQueue.GetInflightFlushFinishedCalls(MakeKey(123)));
        UNIT_ASSERT_VALUES_EQUAL(
            TInflightInfo::EState::PBufferFlushing,
            inflightInfo.GetState());

        inflightInfo.ConfirmFlush(THostIndex{3});
        UNIT_ASSERT_VALUES_EQUAL(
            4u,
            readyQueue.GetInflightFlushFinishedCalls(MakeKey(123)));
        UNIT_ASSERT_VALUES_EQUAL(
            1u,
            readyQueue.GetFlushCompletedCalls(MakeKey(123)));
        UNIT_ASSERT_VALUES_EQUAL(
            TInflightInfo::EState::PBufferFlushed,
            inflightInfo.GetState());
    }

    Y_UNIT_TEST(ShouldRemoveFlushRegistrationWhenFlushCompletesAfterFailure)
    {
        TTestReadyQueue readyQueue;
        TInflightInfo inflightInfo(
            &readyQueue,
            MakeDDisks(4),
            THostMask::MakeEmpty());
        inflightInfo.OnWritten(
            MakePrimaryHosts(4),
            MakePrimaryHosts(4),
            MakePrimaryHosts(4));

        for (THostIndex host: MakeDDisks(4)) {
            Y_UNUSED(inflightInfo.RequestFlush(host));
        }

        // Keep the PBuffer locked so erase registration cannot hide a stale
        // flush registration.
        inflightInfo.LockPBuffer();
        inflightInfo.FlushFailed(THostIndex{3});
        inflightInfo.ConfirmFlush(THostIndex{0});
        inflightInfo.ConfirmFlush(THostIndex{1});
        inflightInfo.ConfirmFlush(THostIndex{2});

        const auto disabled = THostMask::MakeMask({THostIndex{3}});
        inflightInfo.UpdateHosts(THostMask::MakeEmpty(), disabled, disabled);

        UNIT_ASSERT_VALUES_EQUAL(
            TInflightInfo::EState::PBufferFlushed,
            inflightInfo.GetState());
        UNIT_ASSERT_VALUES_EQUAL(
            false,
            readyQueue.ReadyToFlush.contains(MakeKey(123)));

        inflightInfo.UnlockPBuffer();
        for (THostIndex host: MakeDDisks(3)) {
            inflightInfo.RequestErase(host);
        }
        for (THostIndex host: MakeDDisks(3)) {
            inflightInfo.ConfirmErase(host);
        }
    }

    // FlushCompleted is emitted when the PBuffer becomes flushed even if it is
    // locked, while erase registration is postponed until the lock is released.
    Y_UNIT_TEST(ShouldNotifyFlushCompletedWhileLocked)
    {
        TTestReadyQueue readyQueue;
        TInflightInfo inflightInfo(
            &readyQueue,
            MakeDDisks(),
            THostMask::MakeEmpty());
        inflightInfo.OnWritten(
            MakePrimaryHosts(),
            MakePrimaryHosts(),
            MakePrimaryHosts());

        // Lock before flushing completes.
        Y_UNUSED(inflightInfo.RequestFlush(THostIndex{0}));
        Y_UNUSED(inflightInfo.RequestFlush(THostIndex{1}));
        Y_UNUSED(inflightInfo.RequestFlush(THostIndex{2}));
        inflightInfo.LockPBuffer();

        inflightInfo.ConfirmFlush(THostIndex{0});
        inflightInfo.ConfirmFlush(THostIndex{1});
        inflightInfo.ConfirmFlush(THostIndex{2});

        // Flush completed notification is emitted, but the lock suppresses
        // erase registration.
        UNIT_ASSERT_VALUES_EQUAL(
            TInflightInfo::EState::PBufferFlushed,
            inflightInfo.GetState());
        UNIT_ASSERT_VALUES_EQUAL(
            true,
            readyQueue.HasFlushCompleted(MakeKey(123)));
        UNIT_ASSERT_VALUES_EQUAL(
            false,
            readyQueue.IsReadyToEraseContains(MakeKey(123)));
        UNIT_ASSERT_VALUES_EQUAL(
            "[H0,H1,H2]",
            readyQueue.GetFlushCompletedMask(MakeKey(123)));

        // Unlocking in the flushed state finally registers the PBuffer for
        // erase.
        inflightInfo.UnlockPBuffer();
        UNIT_ASSERT_VALUES_EQUAL(
            true,
            readyQueue.IsReadyToEraseContains(MakeKey(123)));

        EraseAll(inflightInfo);
    }

    // A write that is only in the PBufferWritten state (not flushed yet) must
    // never trigger FlushCompleted, even across a lock/unlock cycle.
    Y_UNIT_TEST(ShouldNotNotifyFlushCompletedInWrittenState)
    {
        TTestReadyQueue readyQueue;
        TInflightInfo inflightInfo(
            &readyQueue,
            MakeDDisks(),
            THostMask::MakeEmpty());
        inflightInfo.OnWritten(
            MakePrimaryHosts(),
            MakePrimaryHosts(),
            MakePrimaryHosts());

        // Lock/unlock while still in the written state: no flush happened, so
        // no completion notification may fire.
        inflightInfo.LockPBuffer();
        UNIT_ASSERT_VALUES_EQUAL(
            false,
            readyQueue.HasFlushCompleted(MakeKey(123)));
        inflightInfo.UnlockPBuffer();
        UNIT_ASSERT_VALUES_EQUAL(
            false,
            readyQueue.HasFlushCompleted(MakeKey(123)));

        // Finish flush + erase so the destructor invariants hold.
        FlushAll(inflightInfo);
        EraseAll(inflightInfo);
    }

    // A failed erase drops the host back into the erase-needed set and re-runs
    // the erase-query path, but must not notify FlushCompleted again.
    Y_UNIT_TEST(ShouldNotNotifyFlushCompletedAgainAfterEraseFailed)
    {
        TTestReadyQueue readyQueue;
        TInflightInfo inflightInfo(
            &readyQueue,
            MakeDDisks(),
            THostMask::MakeEmpty());
        inflightInfo.OnWritten(
            MakePrimaryHosts(),
            MakePrimaryHosts(),
            MakePrimaryHosts());

        FlushAll(inflightInfo);
        UNIT_ASSERT_VALUES_EQUAL(
            true,
            readyQueue.HasFlushCompleted(MakeKey(123)));

        // Request erase for host 0 and then fail it. The erase request is
        // retried, but FlushCompleted must not be emitted again.
        inflightInfo.RequestErase(THostIndex{0});
        inflightInfo.EraseFailed(THostIndex{0});

        // EraseFailed re-runs the erase-query path without notifying again.
        UNIT_ASSERT_VALUES_EQUAL(
            1u,
            readyQueue.GetFlushCompletedCalls(MakeKey(123)));
        UNIT_ASSERT_VALUES_EQUAL(
            "[H0,H1,H2]",
            readyQueue.GetFlushCompletedMask(MakeKey(123)));

        EraseAll(inflightInfo);
    }

    // UnRegister now targets a single queue. Locking a written inflight must
    // remove it only from the erase queue while keeping the clone registration
    // of a still-incomplete write intact.
    Y_UNIT_TEST(ShouldTargetOnlyEraseQueueOnUnRegister)
    {
        TTestReadyQueue readyQueue;
        // Recovery constructor: starts in the clone queue.
        TInflightInfo inflightInfo(
            &readyQueue,
            MakeDDisks(),
            THostMask::MakeEmpty());
        inflightInfo.RestorePBuffer(THostIndex{0});
        inflightInfo.RestorePBuffer(THostIndex{1});
        inflightInfo.RestorePBuffer(THostIndex{2});

        // Quorum reached: moved from clone to flush queue.
        UNIT_ASSERT_VALUES_EQUAL(
            false,
            readyQueue.ReadyToClone.contains(MakeKey(123)));
        UNIT_ASSERT_VALUES_EQUAL(
            true,
            readyQueue.ReadyToFlush.contains(MakeKey(123)));

        FlushAll(inflightInfo);
        UNIT_ASSERT_VALUES_EQUAL(
            true,
            readyQueue.ReadyToErase.contains(MakeKey(123)));

        // Locking unregisters only the erase queue, nothing else.
        inflightInfo.LockPBuffer();
        UNIT_ASSERT_VALUES_EQUAL(
            false,
            readyQueue.ReadyToErase.contains(MakeKey(123)));
        UNIT_ASSERT_VALUES_EQUAL(
            false,
            readyQueue.ReadyToClone.contains(MakeKey(123)));

        inflightInfo.UnlockPBuffer();
        UNIT_ASSERT_VALUES_EQUAL(
            true,
            readyQueue.ReadyToErase.contains(MakeKey(123)));

        EraseAll(inflightInfo);
    }

    Y_UNIT_TEST(SetAndGetPersistGeneration)
    {
        TTestReadyQueue readyQueue;
        TInflightInfo inflightInfo(
            &readyQueue,
            MakeDDisks(),
            THostMask::MakeEmpty());

        UNIT_ASSERT_VALUES_EQUAL(0u, inflightInfo.GetPersistGeneration());
        inflightInfo.SetPersistGeneration(42);
        UNIT_ASSERT_VALUES_EQUAL(42u, inflightInfo.GetPersistGeneration());
        TInflightInfo moved(std::move(inflightInfo));
        UNIT_ASSERT_VALUES_EQUAL(42u, moved.GetPersistGeneration());
    }
}

////////////////////////////////////////////////////////////////////////////////

}   // namespace NYdb::NBS::NBlockStore::NStorage::NPartitionDirect
