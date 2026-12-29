#include "dirty_map.h"

#include "pbuffer_key_test_helpers.h"

#include <ydb/core/nbs/cloud/blockstore/libs/common/constants.h>
#include <ydb/core/nbs/cloud/blockstore/libs/storage/partition_direct/model/host_roles.h>
#include <ydb/core/nbs/cloud/blockstore/libs/storage/partition_direct/model/vchunk_config.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NYdb::NBS::NBlockStore::NStorage::NPartitionDirect {

namespace {

////////////////////////////////////////////////////////////////////////////////

constexpr ui64 DefaultVChunkSize = RegionSize / DirectBlockGroupsCount;

TVChunkConfig MakeTestVChunkConfig()
{
    return TVChunkConfig::MakeDefault(
        0,   // VChunkIndex
        DirectBlockGroupHostCount,
        DefaultPrimaryCount);
}

////////////////////////////////////////////////////////////////////////////////

THostMask MakePrimaryHosts()
{
    return THostMask::MakeAll(3);
}

THostMask MakeHostMask(bool b0, bool b1, bool b2, bool b3, bool b4)
{
    THostMask mask;
    if (b0) {
        mask.Set(0);
    }
    if (b1) {
        mask.Set(1);
    }
    if (b2) {
        mask.Set(2);
    }
    if (b3) {
        mask.Set(3);
    }
    if (b4) {
        mask.Set(4);
    }
    return mask;
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE(TDirtyMapTest)
{
    Y_UNIT_TEST(ShouldReadWithoutWrites)
    {
        auto vchunkConfig = MakeTestVChunkConfig();
        TBlocksDirtyMap dirtyMap(
            vchunkConfig,
            DefaultBlockSize,
            DefaultVChunkSize / DefaultBlockSize);

        UNIT_ASSERT_VALUES_EQUAL(
            "H0*{Operational,32768,32768};"
            "H1*{Operational,32768,32768};"
            "H2*{Operational,32768,32768};"
            "H3+{Disabled,0,0};"
            "H4+{Disabled,0,0};",
            dirtyMap.DebugPrintDDiskState());

        // We should be able to get read hints (default DesiredDDisks =
        // primary).
        auto readHint =
            dirtyMap.MakeReadHint(TBlockRange64::WithLength(10, 10));
        UNIT_ASSERT_VALUES_EQUAL(
            "0{[H0,H1,H2][10..19][0..9]};",
            readHint.DebugPrint());

        // Disable host 0
        vchunkConfig.DisableHost(0);
        dirtyMap.UpdateConfig(vchunkConfig);

        readHint = dirtyMap.MakeReadHint(TBlockRange64::WithLength(10, 10));
        UNIT_ASSERT_VALUES_EQUAL(
            "0{[H1,H2][10..19][0..9]};",
            readHint.DebugPrint());
    }

    Y_UNIT_TEST(ShouldResizeHosts)
    {
        auto vchunkConfig = MakeTestVChunkConfig();
        TBlocksDirtyMap dirtyMap(
            vchunkConfig,
            DefaultBlockSize,
            DefaultVChunkSize / DefaultBlockSize);

        vchunkConfig.AppendHost();
        const auto newIdx = static_cast<THostIndex>(5);
        dirtyMap.ResizeHosts(vchunkConfig.GetHostCount());
        dirtyMap.UpdateConfig(vchunkConfig);

        UNIT_ASSERT_VALUES_EQUAL(
            0u,
            dirtyMap.GetPBufferCounters(newIdx).CurrentBytesCount);
        UNIT_ASSERT_STRING_CONTAINS(
            dirtyMap.DebugPrintDDiskState(),
            "H5-{Disabled,0,0}");
    }

    Y_UNIT_TEST(ShouldRespectWatermarksWhenConstruct)
    {
        auto vchunkConfig = MakeTestVChunkConfig();
        vchunkConfig.SetWatermark(0, 30 * DefaultBlockSize);
        vchunkConfig.SetWatermark(2, 40 * DefaultBlockSize);

        TBlocksDirtyMap dirtyMap(
            vchunkConfig,
            DefaultBlockSize,
            DefaultVChunkSize / DefaultBlockSize);

        UNIT_ASSERT_VALUES_EQUAL(
            "H0*{Fresh,30,30};"
            "H1*{Operational,32768,32768};"
            "H2*{Fresh,40,40};"
            "H3+{Disabled,0,0};"
            "H4+{Disabled,0,0};",
            dirtyMap.DebugPrintDDiskState());
    }

    Y_UNIT_TEST(ShouldRespectWatermarksForAddedDDisks)
    {
        auto vchunkConfig = MakeTestVChunkConfig();
        TBlocksDirtyMap dirtyMap(
            vchunkConfig,
            DefaultBlockSize,
            DefaultVChunkSize / DefaultBlockSize);

        vchunkConfig.PromoteHost(3);
        vchunkConfig.SetWatermark(0, 30 * DefaultBlockSize);
        vchunkConfig.SetWatermark(3, 40 * DefaultBlockSize);
        dirtyMap.UpdateConfig(vchunkConfig);
        UNIT_ASSERT_VALUES_EQUAL(
            "H0*{Operational,32768,32768};"
            "H1*{Operational,32768,32768};"
            "H2*{Operational,32768,32768};"
            "H3*{Fresh,40,40};"
            "H4+{Disabled,0,0};",
            dirtyMap.DebugPrintDDiskState());
    }

    Y_UNIT_TEST(ShouldSwitchOffline)
    {
        auto vchunkConfig = MakeTestVChunkConfig();
        // Offline H1
        vchunkConfig.EvacuateHost(1);

        TBlocksDirtyMap dirtyMap(
            vchunkConfig,
            DefaultBlockSize,
            DefaultVChunkSize / DefaultBlockSize);

        UNIT_ASSERT_VALUES_EQUAL(
            "H0*{Operational,32768,32768};"
            "H1-{Disabled,0,0};"
            "H2*{Operational,32768,32768};"
            "H3*{Fresh,0,0};"
            "H4+{Disabled,0,0};",
            dirtyMap.DebugPrintDDiskState());

        // Offline H0
        vchunkConfig.EvacuateHost(0);
        dirtyMap.UpdateConfig(vchunkConfig);
        UNIT_ASSERT_VALUES_EQUAL(
            "H0-{Disabled,0,0};"
            "H1-{Disabled,0,0};"
            "H2*{Operational,32768,32768};"
            "H3*{Fresh,0,0};"
            "H4*{Fresh,0,0};",
            dirtyMap.DebugPrintDDiskState());

        // Can't switch H2 offline
        vchunkConfig.EvacuateHost(2);
        dirtyMap.UpdateConfig(vchunkConfig);
        UNIT_ASSERT_VALUES_EQUAL(
            "H0-{Disabled,0,0};"
            "H1-{Disabled,0,0};"
            "H2-{Operational,32768,32768};"
            "H3*{Fresh,0,0};"
            "H4*{Fresh,0,0};",
            dirtyMap.DebugPrintDDiskState());

        // Offline H3
        vchunkConfig.EvacuateHost(3);
        dirtyMap.UpdateConfig(vchunkConfig);
        UNIT_ASSERT_VALUES_EQUAL(
            "H0-{Disabled,0,0};"
            "H1-{Disabled,0,0};"
            "H2-{Operational,32768,32768};"
            "H3-{Disabled,0,0};"
            "H4*{Fresh,0,0};",
            dirtyMap.DebugPrintDDiskState());

        // Offline H4
        vchunkConfig.EvacuateHost(4);
        dirtyMap.UpdateConfig(vchunkConfig);
        UNIT_ASSERT_VALUES_EQUAL(
            "H0-{Disabled,0,0};"
            "H1-{Disabled,0,0};"
            "H2-{Operational,32768,32768};"
            "H3-{Disabled,0,0};"
            "H4-{Disabled,0,0};",
            dirtyMap.DebugPrintDDiskState());

        // Enable H4
        vchunkConfig.EnableHost(4);
        dirtyMap.UpdateConfig(vchunkConfig);
        UNIT_ASSERT_VALUES_EQUAL(
            "H0-{Disabled,0,0};"
            "H1-{Disabled,0,0};"
            "H2-{Operational,32768,32768};"
            "H3-{Disabled,0,0};"
            "H4*{Fresh,0,0};",
            dirtyMap.DebugPrintDDiskState());

        // Enable H0
        vchunkConfig.EnableHost(0);
        dirtyMap.UpdateConfig(vchunkConfig);
        UNIT_ASSERT_VALUES_EQUAL(
            "H0*{Fresh,0,0};"
            "H1-{Disabled,0,0};"
            "H2-{Operational,32768,32768};"
            "H3-{Disabled,0,0};"
            "H4*{Fresh,0,0};",
            dirtyMap.DebugPrintDDiskState());

        // Enable H1
        vchunkConfig.EnableHost(1);
        dirtyMap.UpdateConfig(vchunkConfig);
        UNIT_ASSERT_VALUES_EQUAL(
            "H0*{Fresh,0,0};"
            "H1+{Disabled,0,0};"
            "H2-{Operational,32768,32768};"
            "H3-{Disabled,0,0};"
            "H4*{Fresh,0,0};",
            dirtyMap.DebugPrintDDiskState());

        // Enable H2
        vchunkConfig.EnableHost(2);
        dirtyMap.UpdateConfig(vchunkConfig);
        UNIT_ASSERT_VALUES_EQUAL(
            "H0*{Fresh,0,0};"
            "H1+{Disabled,0,0};"
            "H2*{Operational,32768,32768};"
            "H3-{Disabled,0,0};"
            "H4*{Fresh,0,0};",
            dirtyMap.DebugPrintDDiskState());

        // Enable H3
        vchunkConfig.EnableHost(3);
        dirtyMap.UpdateConfig(vchunkConfig);
        UNIT_ASSERT_VALUES_EQUAL(
            "H0*{Fresh,0,0};"
            "H1+{Disabled,0,0};"
            "H2*{Operational,32768,32768};"
            "H3+{Disabled,0,0};"
            "H4*{Fresh,0,0};",
            dirtyMap.DebugPrintDDiskState());

        // Can't switch H2 offline
        vchunkConfig.EvacuateHost(2);
        dirtyMap.UpdateConfig(vchunkConfig);
        UNIT_ASSERT_VALUES_EQUAL(
            "H0*{Fresh,0,0};"
            "H1+{Disabled,0,0};"
            "H2-{Operational,32768,32768};"
            "H3+{Disabled,0,0};"
            "H4*{Fresh,0,0};",
            dirtyMap.DebugPrintDDiskState());
    }

    Y_UNIT_TEST(ShouldNotReadFromFresh)
    {
        auto vchunkConfig = MakeTestVChunkConfig();
        TBlocksDirtyMap dirtyMap(
            vchunkConfig,
            DefaultBlockSize,
            DefaultVChunkSize / DefaultBlockSize);

        dirtyMap.MarkFresh(THostIndex{0}, 30 * DefaultBlockSize);
        dirtyMap.MarkFresh(THostIndex{2}, 40 * DefaultBlockSize);

        UNIT_ASSERT_VALUES_EQUAL(
            "H0*{Fresh,30,30};"
            "H1*{Operational,32768,32768};"
            "H2*{Fresh,40,40};"
            "H3+{Disabled,0,0};"
            "H4+{Disabled,0,0};",
            dirtyMap.DebugPrintDDiskState());

        // Read below fresh watermark
        auto readHint =
            dirtyMap.MakeReadHint(TBlockRange64::WithLength(10, 10));
        UNIT_ASSERT_VALUES_EQUAL(
            "0{[H0,H1,H2][10..19][0..9]};",
            readHint.DebugPrint());

        // Read crossed fresh watermark
        readHint = dirtyMap.MakeReadHint(TBlockRange64::WithLength(25, 10));
        UNIT_ASSERT_VALUES_EQUAL(
            "0{[H1,H2][25..34][0..9]};",
            readHint.DebugPrint());

        // Read above fresh watermark
        readHint = dirtyMap.MakeReadHint(TBlockRange64::WithLength(30, 10));
        UNIT_ASSERT_VALUES_EQUAL(
            "0{[H1,H2][30..39][0..9]};",
            readHint.DebugPrint());

        // Read above fresh watermark
        readHint = dirtyMap.MakeReadHint(TBlockRange64::WithLength(40, 10));
        UNIT_ASSERT_VALUES_EQUAL(
            "0{[H1][40..49][0..9]};",
            readHint.DebugPrint());
    }

    Y_UNIT_TEST(ShouldReadAfterWriteFinished)
    {
        auto vchunkConfig = MakeTestVChunkConfig();
        TBlocksDirtyMap dirtyMap(
            vchunkConfig,
            DefaultBlockSize,
            DefaultVChunkSize / DefaultBlockSize);

        dirtyMap.RegisterInflightWrite(
            MakeKey(123),
            TBlockRange64::WithLength(10, 10));
        dirtyMap.WriteFinished(
            MakeKey(123),
            TBlockRange64::WithLength(10, 10),
            MakePrimaryHosts(),
            MakePrimaryHosts());

        // After write, we should be able to get read hints (read from
        // confirmed PBuffers — hosts {0,1,2}).
        auto readHint =
            dirtyMap.MakeReadHint(TBlockRange64::WithLength(10, 10));
        UNIT_ASSERT_VALUES_EQUAL(
            "123{[H0,H1,H2][10..19][0..9]};",
            readHint.DebugPrint());

        // Disable host 0.
        vchunkConfig.DisableHost(0);
        dirtyMap.UpdateConfig(vchunkConfig);

        readHint = dirtyMap.MakeReadHint(TBlockRange64::WithLength(10, 10));
        // WriteConfirmed mask is {0,1,2}; host 0 is disabled, so it is
        // excluded from the read mask.
        UNIT_ASSERT_VALUES_EQUAL(
            "123{[H1,H2][10..19][0..9]};",
            readHint.DebugPrint());

        // Counters on primary PBuffers contain one record with 40960 bytes
        for (THostIndex h: MakePrimaryHosts()) {
            auto counters = dirtyMap.GetPBufferCounters(h);
            UNIT_ASSERT_VALUES_EQUAL(1, counters.CurrentRecordsCount);
            UNIT_ASSERT_VALUES_EQUAL(40960, counters.CurrentBytesCount);
            UNIT_ASSERT_VALUES_EQUAL(1, counters.TotalRecordsCount);
            UNIT_ASSERT_VALUES_EQUAL(40960, counters.TotalBytesCount);

            UNIT_ASSERT_VALUES_EQUAL(0, counters.CurrentLockedRecordsCount);
            UNIT_ASSERT_VALUES_EQUAL(0, counters.CurrentLockedBytesCount);
            UNIT_ASSERT_VALUES_EQUAL(0, counters.TotalLockedRecordsCount);
            UNIT_ASSERT_VALUES_EQUAL(0, counters.TotalLockedBytesCount);
        }
    }

    Y_UNIT_TEST(ShouldReadAfterWriteFinishedFromLastLsn)
    {
        auto vchunkConfig = MakeTestVChunkConfig();
        TBlocksDirtyMap dirtyMap(
            vchunkConfig,
            DefaultBlockSize,
            DefaultVChunkSize / DefaultBlockSize);

        dirtyMap.RegisterInflightWrite(
            MakeKey(123),
            TBlockRange64::WithLength(10, 10));
        dirtyMap.WriteFinished(
            MakeKey(123),
            TBlockRange64::WithLength(10, 10),
            MakePrimaryHosts(),
            MakePrimaryHosts());

        dirtyMap.RegisterInflightWrite(
            MakeKey(124),
            TBlockRange64::WithLength(10, 10));
        dirtyMap.WriteFinished(
            MakeKey(124),
            TBlockRange64::WithLength(10, 10),
            MakeHostMask(true, true, false, true, false),
            MakeHostMask(true, true, false, true, false));

        // After write, we should be able to get read hints
        auto readHint =
            dirtyMap.MakeReadHint(TBlockRange64::WithLength(10, 10));
        UNIT_ASSERT_VALUES_EQUAL(
            "124{[H0,H1,H3][10..19][0..9]};",
            readHint.DebugPrint());

        // Disable host 0
        vchunkConfig.DisableHost(0);
        dirtyMap.UpdateConfig(vchunkConfig);

        readHint = dirtyMap.MakeReadHint(TBlockRange64::WithLength(10, 10));
        UNIT_ASSERT_VALUES_EQUAL(
            "124{[H1,H3][10..19][0..9]};",
            readHint.DebugPrint());

        readHint.RangeHints[0].Lock.Arm();

        {
            // Host 0 contains two records, one locked for read
            auto counters = dirtyMap.GetPBufferCounters(THostIndex{0});
            UNIT_ASSERT_VALUES_EQUAL(2, counters.CurrentRecordsCount);
            UNIT_ASSERT_VALUES_EQUAL(81920, counters.CurrentBytesCount);
            UNIT_ASSERT_VALUES_EQUAL(2, counters.TotalRecordsCount);
            UNIT_ASSERT_VALUES_EQUAL(81920, counters.TotalBytesCount);

            UNIT_ASSERT_VALUES_EQUAL(1, counters.CurrentLockedRecordsCount);
            UNIT_ASSERT_VALUES_EQUAL(40960, counters.CurrentLockedBytesCount);
            UNIT_ASSERT_VALUES_EQUAL(1, counters.TotalLockedRecordsCount);
            UNIT_ASSERT_VALUES_EQUAL(40960, counters.TotalLockedBytesCount);
        }
        {
            // Host 3 contains one record, one locked for read
            auto counters = dirtyMap.GetPBufferCounters(THostIndex{3});
            UNIT_ASSERT_VALUES_EQUAL(1, counters.CurrentRecordsCount);
            UNIT_ASSERT_VALUES_EQUAL(40960, counters.CurrentBytesCount);
            UNIT_ASSERT_VALUES_EQUAL(1, counters.TotalRecordsCount);
            UNIT_ASSERT_VALUES_EQUAL(40960, counters.TotalBytesCount);

            UNIT_ASSERT_VALUES_EQUAL(1, counters.CurrentLockedRecordsCount);
            UNIT_ASSERT_VALUES_EQUAL(40960, counters.CurrentLockedBytesCount);
            UNIT_ASSERT_VALUES_EQUAL(1, counters.TotalLockedRecordsCount);
            UNIT_ASSERT_VALUES_EQUAL(40960, counters.TotalLockedBytesCount);
        }
    }

    Y_UNIT_TEST(ShouldWriteAndFlushAndErase)
    {
        const auto vchunkConfig = MakeTestVChunkConfig();
        TBlocksDirtyMap dirtyMap(
            vchunkConfig,
            DefaultBlockSize,
            DefaultVChunkSize / DefaultBlockSize);

        // Without write, we should not get flush hints
        auto flushHint = dirtyMap.MakeFlushHint(1);
        UNIT_ASSERT_EQUAL(true, flushHint.Empty());

        const THostMask requested = MakePrimaryHosts();
        const THostMask confirmed = MakePrimaryHosts();

        // Flush commands should be generated after completing the required
        // number of write operations.
        dirtyMap.RegisterInflightWrite(
            MakeKey(123),
            TBlockRange64::WithLength(10, 10));
        dirtyMap.WriteFinished(
            MakeKey(123),
            TBlockRange64::WithLength(10, 10),
            requested,
            confirmed);

        // WriteFinished should generate one inflight item
        UNIT_ASSERT_VALUES_EQUAL(1, dirtyMap.GetInflightCount());

        flushHint = dirtyMap.MakeFlushHint(2);
        UNIT_ASSERT_EQUAL(true, flushHint.Empty());

        dirtyMap.RegisterInflightWrite(
            MakeKey(124),
            TBlockRange64::WithLength(20, 10));
        dirtyMap.WriteFinished(
            MakeKey(124),
            TBlockRange64::WithLength(20, 10),
            requested,
            confirmed);

        // Second writeFinished should generate one more inflight item
        UNIT_ASSERT_VALUES_EQUAL(2, dirtyMap.GetInflightCount());

        flushHint = dirtyMap.MakeFlushHint(2);
        UNIT_ASSERT_VALUES_EQUAL(
            "H0->H0:123[10..19],124[20..29];"
            "H1->H1:123[10..19],124[20..29];"
            "H2->H2:123[10..19],124[20..29];",
            flushHint.DebugPrint());
        // Erase hints should be generated after completing flushing.
        auto eraseHints = dirtyMap.MakeEraseHint(2);
        UNIT_ASSERT_EQUAL(true, eraseHints.Empty());

        // After getting flush hints, we should not get it once again
        {
            auto flushHint = dirtyMap.MakeFlushHint(2);
            UNIT_ASSERT_EQUAL(true, flushHint.Empty());
        }

        // After getting flushing errors, we should get flush hints again
        dirtyMap.FlushFinished(
            THostRoute{.SourceHostIndex = 0, .DestinationHostIndex = 0},
            {MakeKey(123), MakeKey(124)},
            {});
        dirtyMap.FlushFinished(
            THostRoute{.SourceHostIndex = 1, .DestinationHostIndex = 1},
            {MakeKey(123), MakeKey(124)},
            {});
        dirtyMap.FlushFinished(
            THostRoute{.SourceHostIndex = 2, .DestinationHostIndex = 2},
            {},
            {MakeKey(123), MakeKey(124)});

        flushHint = dirtyMap.MakeFlushHint(2);
        UNIT_ASSERT_EQUAL(false, flushHint.Empty());
        UNIT_ASSERT_VALUES_EQUAL(
            "H2->H2:123[10..19],124[20..29];",
            flushHint.DebugPrint());

        // Complete flushing to third ddisk
        dirtyMap.FlushFinished(
            THostRoute{.SourceHostIndex = 2, .DestinationHostIndex = 2},
            {MakeKey(123), MakeKey(124)},
            {});

        // Erase hints should be generated after completing the required
        // number of write operations.
        eraseHints = dirtyMap.MakeEraseHint(2);
        UNIT_ASSERT_VALUES_EQUAL(
            "H0:1:123,1:124;"
            "H1:1:123,1:124;"
            "H2:1:123,1:124;",
            eraseHints.DebugPrint());

        // After getting erase hints, we should not get it once again
        {
            auto eraseHint = dirtyMap.MakeEraseHint(2);
            UNIT_ASSERT_EQUAL(true, eraseHint.Empty());
        }

        // After getting erasing errors, we should get erase hints again
        dirtyMap.EraseFinished(THostIndex{0}, {MakeKey(123), MakeKey(124)}, {});
        dirtyMap.EraseFinished(THostIndex{1}, {MakeKey(123), MakeKey(124)}, {});
        dirtyMap.EraseFinished(THostIndex{2}, {}, {MakeKey(123), MakeKey(124)});

        eraseHints = dirtyMap.MakeEraseHint(2);
        UNIT_ASSERT_VALUES_EQUAL("H2:1:123,1:124;", eraseHints.DebugPrint());

        // Should still have two inflight items
        UNIT_ASSERT_VALUES_EQUAL(2, dirtyMap.GetInflightCount());

        // Complete erasing from third pbuffer
        dirtyMap.EraseFinished(THostIndex{2}, {MakeKey(123), MakeKey(124)}, {});
        eraseHints = dirtyMap.MakeEraseHint(2);
        UNIT_ASSERT_EQUAL(true, eraseHints.Empty());

        // Should remove inflight items
        UNIT_ASSERT_VALUES_EQUAL(0, dirtyMap.GetInflightCount());

        // All current counters back to zero.
        for (THostIndex h: MakePrimaryHosts()) {
            auto counters = dirtyMap.GetPBufferCounters(h);
            UNIT_ASSERT_VALUES_EQUAL(0, counters.CurrentRecordsCount);
            UNIT_ASSERT_VALUES_EQUAL(0, counters.CurrentBytesCount);
            UNIT_ASSERT_VALUES_EQUAL(2, counters.TotalRecordsCount);
            UNIT_ASSERT_VALUES_EQUAL(81920, counters.TotalBytesCount);
        }
    }

    Y_UNIT_TEST(ShouldReportSafeBarrierForErase)
    {
        const auto vchunkConfig = MakeTestVChunkConfig();
        TBlocksDirtyMap dirtyMap(
            vchunkConfig,
            DefaultBlockSize,
            DefaultVChunkSize / DefaultBlockSize);

        const THostMask requested = MakePrimaryHosts();
        const THostMask confirmed = MakePrimaryHosts();
        const auto range1 = TBlockRange64::WithLength(10, 10);
        const auto range2 = TBlockRange64::WithLength(20, 10);

        // No inflight writes mean no safe barrier.
        UNIT_ASSERT(!dirtyMap.GetSafeBarrierForErase().has_value());

        // A write counts towards the barrier from the moment it is registered
        // (pending), before any PBuffer acknowledges it.
        dirtyMap.RegisterInflightWrite(MakeKey(123), range1);
        UNIT_ASSERT_VALUES_EQUAL(123, dirtyMap.GetSafeBarrierForErase()->Lsn);

        // The barrier tracks the minimum inflight lsn.
        dirtyMap.RegisterInflightWrite(MakeKey(124), range2);
        UNIT_ASSERT_VALUES_EQUAL(123, dirtyMap.GetSafeBarrierForErase()->Lsn);

        // The lsn stays inflight through the written and flushed states, so the
        // barrier does not advance past a not-yet-erased write.
        dirtyMap.WriteFinished(MakeKey(123), range1, requested, confirmed);
        dirtyMap.WriteFinished(MakeKey(124), range2, requested, confirmed);
        UNIT_ASSERT_VALUES_EQUAL(123, dirtyMap.GetSafeBarrierForErase()->Lsn);

        auto flushHint = dirtyMap.MakeFlushHint(2);
        UNIT_ASSERT(!flushHint.Empty());
        UNIT_ASSERT_VALUES_EQUAL(123, dirtyMap.GetSafeBarrierForErase()->Lsn);
        dirtyMap.FlushFinished(
            THostRoute{.SourceHostIndex = 0, .DestinationHostIndex = 0},
            {MakeKey(123), MakeKey(124)},
            {});
        dirtyMap.FlushFinished(
            THostRoute{.SourceHostIndex = 1, .DestinationHostIndex = 1},
            {MakeKey(123), MakeKey(124)},
            {});
        dirtyMap.FlushFinished(
            THostRoute{.SourceHostIndex = 2, .DestinationHostIndex = 2},
            {MakeKey(123), MakeKey(124)},
            {});
        UNIT_ASSERT_VALUES_EQUAL(123, dirtyMap.GetSafeBarrierForErase()->Lsn);

        // Erasing lsn 123 from only a sub-quorum of hosts keeps it inflight, so
        // the barrier is still held at 123.
        auto eraseHint = dirtyMap.MakeEraseHint(2);
        UNIT_ASSERT(!eraseHint.Empty());
        dirtyMap.EraseFinished(THostIndex{0}, {MakeKey(123)}, {});
        dirtyMap.EraseFinished(THostIndex{1}, {MakeKey(123)}, {});
        UNIT_ASSERT_VALUES_EQUAL(123, dirtyMap.GetSafeBarrierForErase()->Lsn);

        // Once 123 is erased everywhere it leaves the inflight map and the
        // barrier advances to 124.
        dirtyMap.EraseFinished(THostIndex{2}, {MakeKey(123)}, {});
        UNIT_ASSERT_VALUES_EQUAL(124, dirtyMap.GetSafeBarrierForErase()->Lsn);

        // Erasing 124 everywhere drains the map -> no barrier.
        dirtyMap.EraseFinished(THostIndex{0}, {MakeKey(124)}, {});
        dirtyMap.EraseFinished(THostIndex{1}, {MakeKey(124)}, {});
        dirtyMap.EraseFinished(THostIndex{2}, {MakeKey(124)}, {});
        UNIT_ASSERT(!dirtyMap.GetSafeBarrierForErase().has_value());
        UNIT_ASSERT_VALUES_EQUAL(0, dirtyMap.GetInflightCount());
    }

    Y_UNIT_TEST(ShouldNotHoldSafeBarrierForSubQuorumWrite)
    {
        const auto vchunkConfig = MakeTestVChunkConfig();
        TBlocksDirtyMap dirtyMap(
            vchunkConfig,
            DefaultBlockSize,
            DefaultVChunkSize / DefaultBlockSize);

        const auto range = TBlockRange64::WithLength(10, 10);

        // A registered (pending) write holds the barrier.
        dirtyMap.RegisterInflightWrite(MakeKey(123), range);
        UNIT_ASSERT_VALUES_EQUAL(123, dirtyMap.GetSafeBarrierForErase()->Lsn);

        // A write that fails to reach a quorum of PBuffers drops its pending
        // entry and stops holding the barrier.
        dirtyMap.WriteFinished(
            MakeKey(123),
            range,
            MakePrimaryHosts(),
            MakeHostMask(true, true, false, false, false));   // 2 < quorum 3
        UNIT_ASSERT(!dirtyMap.GetSafeBarrierForErase().has_value());
        UNIT_ASSERT_VALUES_EQUAL(0, dirtyMap.GetInflightCount());
    }

    Y_UNIT_TEST(ShouldWriteAndFlushAndEraseWhenAdditionalHandOffDesired)
    {
        auto vchunkConfig = MakeTestVChunkConfig();
        TBlocksDirtyMap dirtyMap(
            vchunkConfig,
            DefaultBlockSize,
            DefaultVChunkSize / DefaultBlockSize);

        // Promote hand-off H3 to primary.
        vchunkConfig.PromoteHost(3);
        vchunkConfig.SetWatermark(3, DefaultBlockSize * 1024);
        dirtyMap.UpdateConfig(vchunkConfig);
        UNIT_ASSERT_VALUES_EQUAL(
            "H0*{Operational,32768,32768};"
            "H1*{Operational,32768,32768};"
            "H2*{Operational,32768,32768};"
            "H3*{Fresh,1024,1024};"
            "H4+{Disabled,0,0};",
            dirtyMap.DebugPrintDDiskState());

        // Written to 2 primary and 1 hand-off
        const THostMask requested =
            MakeHostMask(false, true, true, true, false);
        const THostMask confirmed = requested;

        dirtyMap.RegisterInflightWrite(
            MakeKey(123),
            TBlockRange64::WithLength(10, 10));
        dirtyMap.WriteFinished(
            MakeKey(123),
            TBlockRange64::WithLength(10, 10),
            requested,
            confirmed);

        auto flushHint = dirtyMap.MakeFlushHint(1);
        UNIT_ASSERT_VALUES_EQUAL(
            "H1->H0:123[10..19];"   // Cross-node
            "H1->H1:123[10..19];"
            "H2->H2:123[10..19];"
            "H3->H3:123[10..19];",
            flushHint.DebugPrint());

        // Finish flushes
        for (const auto& [route, hint]: flushHint.GetAllHints()) {
            dirtyMap.FlushFinished(route, MakePBufferKeys(hint.Segments), {});
        }

        // Erase hints
        auto eraseHints = dirtyMap.MakeEraseHint(1);
        UNIT_ASSERT_VALUES_EQUAL(
            "H1:1:123;"
            "H2:1:123;"
            "H3:1:123;",
            eraseHints.DebugPrint());

        // Finish erasing
        for (const auto& [host, hint]: eraseHints.GetAllHints()) {
            dirtyMap.EraseFinished(host, MakePBufferKeys(hint.Segments), {});
        }
    }

    Y_UNIT_TEST(ShouldWriteAndFlushAndEraseWithOneDisabled)
    {
        auto vchunkConfig = MakeTestVChunkConfig();

        // Host 0 disabled, hosts 1,2,3 primary, host 4 hand-off.
        vchunkConfig.PromoteHost(3);
        TString error;
        vchunkConfig.EvacuateHost(0);
        UNIT_ASSERT_VALUES_EQUAL("", error);
        vchunkConfig.SetWatermark(3, DefaultBlockSize * 1024);

        TBlocksDirtyMap dirtyMap(
            vchunkConfig,
            DefaultBlockSize,
            DefaultVChunkSize / DefaultBlockSize);

        // Written to two primary and one hand-off
        const THostMask requested =
            MakeHostMask(false, true, true, true, false);
        const THostMask confirmed = requested;

        dirtyMap.RegisterInflightWrite(
            MakeKey(123),
            TBlockRange64::WithLength(10, 10));
        dirtyMap.WriteFinished(
            MakeKey(123),
            TBlockRange64::WithLength(10, 10),
            requested,
            confirmed);

        auto flushHint = dirtyMap.MakeFlushHint(1);
        UNIT_ASSERT_VALUES_EQUAL(
            "H1->H1:123[10..19];"
            "H2->H2:123[10..19];"
            "H3->H3:123[10..19];",
            flushHint.DebugPrint());

        // Finish flushes
        for (const auto& [route, hint]: flushHint.GetAllHints()) {
            dirtyMap.FlushFinished(route, MakePBufferKeys(hint.Segments), {});
        }

        // Erase hints
        auto eraseHints = dirtyMap.MakeEraseHint(1);
        UNIT_ASSERT_VALUES_EQUAL(
            "H1:1:123;"
            "H2:1:123;"
            "H3:1:123;",
            eraseHints.DebugPrint());

        // Finish erasing
        for (const auto& [host, hint]: eraseHints.GetAllHints()) {
            dirtyMap.EraseFinished(host, MakePBufferKeys(hint.Segments), {});
        }
    }

    Y_UNIT_TEST(ShouldWriteAndFlushAndEraseWithTwoDisabled)
    {
        auto vchunkConfig = MakeTestVChunkConfig();

        // Hosts 0,1 disabled; hosts 2,3,4 are primary.
        TString error;
        vchunkConfig.EvacuateHost(0);
        UNIT_ASSERT_VALUES_EQUAL("", error);
        vchunkConfig.EvacuateHost(1);
        UNIT_ASSERT_VALUES_EQUAL("", error);
        vchunkConfig.SetWatermark(3, DefaultBlockSize * 1024);
        vchunkConfig.SetWatermark(4, DefaultBlockSize * 1024);

        TBlocksDirtyMap dirtyMap(
            vchunkConfig,
            DefaultBlockSize,
            DefaultVChunkSize / DefaultBlockSize);
        UNIT_ASSERT_VALUES_EQUAL(
            "H0-{Disabled,0,0};"
            "H1-{Disabled,0,0};"
            "H2*{Operational,32768,32768};"
            "H3*{Fresh,1024,1024};"
            "H4*{Fresh,1024,1024};",
            dirtyMap.DebugPrintDDiskState());

        // Written to one primary and two hand-off
        const THostMask requested =
            MakeHostMask(false, false, true, true, true);
        const THostMask confirmed = requested;

        dirtyMap.RegisterInflightWrite(
            MakeKey(123),
            TBlockRange64::WithLength(10, 10));
        dirtyMap.WriteFinished(
            MakeKey(123),
            TBlockRange64::WithLength(10, 10),
            requested,
            confirmed);

        auto flushHint = dirtyMap.MakeFlushHint(1);
        UNIT_ASSERT_VALUES_EQUAL(
            "H2->H2:123[10..19];"
            "H3->H3:123[10..19];"
            "H4->H4:123[10..19];",
            flushHint.DebugPrint());

        // Finish flushes
        for (const auto& [route, hint]: flushHint.GetAllHints()) {
            dirtyMap.FlushFinished(route, MakePBufferKeys(hint.Segments), {});
        }

        // Erase hints
        auto eraseHints = dirtyMap.MakeEraseHint(1);
        UNIT_ASSERT_VALUES_EQUAL(
            "H2:1:123;"
            "H3:1:123;"
            "H4:1:123;",
            eraseHints.DebugPrint());

        // Finish erasing
        for (const auto& [host, hint]: eraseHints.GetAllHints()) {
            dirtyMap.EraseFinished(host, MakePBufferKeys(hint.Segments), {});
        }
    }

    Y_UNIT_TEST(ShouldNotFlushAndEraseFromDisabled)
    {
        auto vchunkConfig = MakeTestVChunkConfig();
        // Host 0 disabled; hosts 1,2,3 primary; host 4 hand-off.
        vchunkConfig.EvacuateHost(0);
        vchunkConfig.SetWatermark(3, DefaultBlockSize * 1024);

        TBlocksDirtyMap dirtyMap(
            vchunkConfig,
            DefaultBlockSize,
            DefaultVChunkSize / DefaultBlockSize);
        UNIT_ASSERT_VALUES_EQUAL(
            "H0-{Disabled,0,0};"
            "H1*{Operational,32768,32768};"
            "H2*{Operational,32768,32768};"
            "H3*{Fresh,1024,1024};"
            "H4+{Disabled,0,0};",
            dirtyMap.DebugPrintDDiskState());

        // Written to all 3 primary PBuffers (hosts 0,1,2). Host 0 is disabled,
        // but the data is still on its PBuffer.
        const THostMask requested =
            MakeHostMask(true, true, true, false, false);
        const THostMask confirmed = requested;

        dirtyMap.RegisterInflightWrite(
            MakeKey(123),
            TBlockRange64::WithLength(10, 10));
        dirtyMap.WriteFinished(
            MakeKey(123),
            TBlockRange64::WithLength(10, 10),
            requested,
            confirmed);

        auto flushHint = dirtyMap.MakeFlushHint(1);
        UNIT_ASSERT_VALUES_EQUAL(
            "H1->H1:123[10..19];"
            "H1->H3:123[10..19];"
            "H2->H2:123[10..19];",
            flushHint.DebugPrint());

        // Finish flushes
        for (const auto& [route, hint]: flushHint.GetAllHints()) {
            dirtyMap.FlushFinished(route, MakePBufferKeys(hint.Segments), {});
        }

        // Erase hints
        auto eraseHints = dirtyMap.MakeEraseHint(1);
        UNIT_ASSERT_VALUES_EQUAL(
            "H1:1:123;"
            "H2:1:123;",
            eraseHints.DebugPrint());

        // Finish erasing
        for (const auto& [host, hint]: eraseHints.GetAllHints()) {
            dirtyMap.EraseFinished(host, MakePBufferKeys(hint.Segments), {});
        }

        // Should remove inflight items
        UNIT_ASSERT_VALUES_EQUAL(0, dirtyMap.GetInflightCount());
    }

    Y_UNIT_TEST(ShouldNotFlushOverWriteWatermark)
    {
        auto vchunkConfig = MakeTestVChunkConfig();
        // Enable 4 DDisks (hosts 0,1,2,3 primary)
        // Available DDisks is enough for a quorum.
        vchunkConfig.PromoteHost(3);
        vchunkConfig.SetWatermark(3, DefaultBlockSize * 1024);
        TBlocksDirtyMap dirtyMap(
            vchunkConfig,
            DefaultBlockSize,
            DefaultVChunkSize / DefaultBlockSize);

        dirtyMap.SetFlushWatermark(THostIndex{2}, 100 * DefaultBlockSize);

        const THostMask requested =
            MakeHostMask(true, true, true, false, false);
        const THostMask confirmed = requested;

        // Range below write watermark. Should be flushed to 4 ddisks.
        dirtyMap.RegisterInflightWrite(
            MakeKey(123),
            TBlockRange64::WithLength(10, 10));
        dirtyMap.WriteFinished(
            MakeKey(123),
            TBlockRange64::WithLength(10, 10),
            requested,
            confirmed);
        // Range cross write watermark. Should be flushed to 4 ddisks.
        dirtyMap.RegisterInflightWrite(
            MakeKey(124),
            TBlockRange64::WithLength(95, 10));
        dirtyMap.WriteFinished(
            MakeKey(124),
            TBlockRange64::WithLength(95, 10),
            requested,
            confirmed);
        // Range over write watermark. Should be flushed to 3 ddisks.
        dirtyMap.RegisterInflightWrite(
            MakeKey(125),
            TBlockRange64::WithLength(100, 10));
        dirtyMap.WriteFinished(
            MakeKey(125),
            TBlockRange64::WithLength(100, 10),
            requested,
            confirmed);

        auto flushHint = dirtyMap.MakeFlushHint(3);
        UNIT_ASSERT_VALUES_EQUAL(
            "H0->H0:123[10..19],124[95..104];"
            "H0->H3:123[10..19],124[95..104];"
            "H1->H1:123[10..19],124[95..104];"
            "H2->H2:123[10..19],124[95..104];",
            flushHint.DebugPrint());
        for (const auto& [route, hint]: flushHint.GetAllHints()) {
            dirtyMap.FlushFinished(route, MakePBufferKeys(hint.Segments), {});
        }
        UNIT_ASSERT_VALUES_EQUAL(
            "H0->H0:125[100..109];"
            "H0->H3:125[100..109];"
            "H1->H1:125[100..109];",
            dirtyMap.MakeFlushHint(1).DebugPrint());
    }

    Y_UNIT_TEST(ShouldBlockFlushOverWriteWatermark)
    {
        const auto vchunkConfig = MakeTestVChunkConfig();
        TBlocksDirtyMap dirtyMap(
            vchunkConfig,
            DefaultBlockSize,
            DefaultVChunkSize / DefaultBlockSize);

        // Only 3 DDisks available by default. For some requests, ddisk will not
        // be sufficient for quorum.
        dirtyMap.SetFlushWatermark(THostIndex{2}, 100 * DefaultBlockSize);

        const THostMask requested =
            MakeHostMask(true, true, true, false, false);
        const THostMask confirmed = requested;

        // Range below write watermark. Should be flushed.
        dirtyMap.RegisterInflightWrite(
            MakeKey(123),
            TBlockRange64::WithLength(10, 10));
        dirtyMap.WriteFinished(
            MakeKey(123),
            TBlockRange64::WithLength(10, 10),
            requested,
            confirmed);
        // Range cross write watermark. Should be flushed.
        dirtyMap.RegisterInflightWrite(
            MakeKey(124),
            TBlockRange64::WithLength(95, 10));
        dirtyMap.WriteFinished(
            MakeKey(124),
            TBlockRange64::WithLength(95, 10),
            requested,
            confirmed);
        // Range over write watermark. Should be flushed only to healthy DDisks.
        dirtyMap.RegisterInflightWrite(
            MakeKey(125),
            TBlockRange64::WithLength(100, 10));
        dirtyMap.WriteFinished(
            MakeKey(125),
            TBlockRange64::WithLength(100, 10),
            requested,
            confirmed);

        auto flushHint = dirtyMap.MakeFlushHint(3);
        UNIT_ASSERT_VALUES_EQUAL(
            "H0->H0:123[10..19],124[95..104];"
            "H1->H1:123[10..19],124[95..104];"
            "H2->H2:123[10..19],124[95..104];",
            flushHint.DebugPrint());
        for (const auto& [route, hint]: flushHint.GetAllHints()) {
            dirtyMap.FlushFinished(route, MakePBufferKeys(hint.Segments), {});
        }
        UNIT_ASSERT_VALUES_EQUAL(
            "H0->H0:125[100..109];"
            "H1->H1:125[100..109];",
            dirtyMap.MakeFlushHint(1).DebugPrint());
    }

    Y_UNIT_TEST(ShouldLockPBuffer)
    {
        const auto vchunkConfig = MakeTestVChunkConfig();
        TBlocksDirtyMap dirtyMap(
            vchunkConfig,
            DefaultBlockSize,
            DefaultVChunkSize / DefaultBlockSize);

        dirtyMap.RegisterInflightWrite(
            MakeKey(123),
            TBlockRange64::WithLength(10, 10));
        dirtyMap.WriteFinished(
            MakeKey(123),
            TBlockRange64::WithLength(10, 10),
            MakePrimaryHosts(),
            MakePrimaryHosts());

        auto flushHint = dirtyMap.MakeFlushHint(1);
        UNIT_ASSERT_EQUAL(false, flushHint.Empty());
        for (const auto& [route, flush]: flushHint.GetAllHints()) {
            dirtyMap.FlushFinished(
                route,
                {MakePBufferKeys(flush.Segments)},
                {});
        }

        // Lock pbuffer
        dirtyMap.LockPBuffer(MakeKey(123));

        // Erase hints should not be generated when PBuffer is locked.
        auto eraseHints = dirtyMap.MakeEraseHint(1);
        UNIT_ASSERT_EQUAL(true, eraseHints.Empty());

        // UnLock pbuffer
        dirtyMap.UnlockPBuffer(MakeKey(123));

        // Erase hints should be generated when PBuffer is unlocked.
        eraseHints = dirtyMap.MakeEraseHint(1);
        UNIT_ASSERT_EQUAL(false, eraseHints.Empty());
    }

    Y_UNIT_TEST(ShouldLockDDisk)
    {
        const auto vchunkConfig = MakeTestVChunkConfig();
        TBlocksDirtyMap dirtyMap(
            vchunkConfig,
            DefaultBlockSize,
            DefaultVChunkSize / DefaultBlockSize);
        const THostMask mask = MakePrimaryHosts();

        // Lock range on DDisk (for reading).
        auto lockHandle =
            dirtyMap.LockDDiskRange(TBlockRange64::WithLength(5, 10), mask);

        // User write to overlapped with locked range.
        dirtyMap.RegisterInflightWrite(
            MakeKey(123),
            TBlockRange64::WithLength(10, 10));
        dirtyMap.WriteFinished(
            MakeKey(123),
            TBlockRange64::WithLength(10, 10),
            MakePrimaryHosts(),
            MakePrimaryHosts());

        // Flush hints should not be generated when DDisk is locked.
        auto flushHint = dirtyMap.MakeFlushHint(1);
        UNIT_ASSERT_EQUAL(true, flushHint.Empty());

        // Unlock DDisk
        dirtyMap.UnLockDDiskRange(lockHandle);

        // FLush hints should be generated after DDisk is unlocked.
        auto eraseHints = dirtyMap.MakeEraseHint(1);
        UNIT_ASSERT_EQUAL(true, eraseHints.Empty());
    }

    Y_UNIT_TEST(ShouldDistinguishRestoredRecordsWithTheSameLsn)
    {
        const auto config = MakeTestVChunkConfig();
        TBlocksDirtyMap dirtyMap(
            config,
            DefaultBlockSize,
            DefaultVChunkSize / DefaultBlockSize);

        const TPBufferKey older{.Generation = 7, .Lsn = 1};
        const TPBufferKey newer{.Generation = 8, .Lsn = 1};
        const auto left = TBlockRange64::WithLength(0, 10);
        const auto right = TBlockRange64::WithLength(5, 10);
        for (THostIndex host = 0; host < 3; ++host) {
            dirtyMap.RestorePBuffer(newer, right, host);
            dirtyMap.RestorePBuffer(older, left, host);
        }

        auto read = dirtyMap.MakeReadHint(TBlockRange64::WithLength(0, 15));
        UNIT_ASSERT_VALUES_EQUAL(2, read.RangeHints.size());
        UNIT_ASSERT(read.RangeHints[0].PBufferKey == older);
        UNIT_ASSERT(read.RangeHints[1].PBufferKey == newer);
        UNIT_ASSERT(dirtyMap.GetSafeBarrierForErase() == older);
    }

    Y_UNIT_TEST(ShouldTrackTemporaryOutageAcrossGenerations)
    {
        for (bool fail: {false, true}) {
            const TPBufferKey older{.Generation = 7, .Lsn = 1};
            const TPBufferKey newer{.Generation = 8, .Lsn = 1};
            auto config = MakeTestVChunkConfig();
            TBlocksDirtyMap map(
                config,
                DefaultBlockSize,
                DefaultVChunkSize / DefaultBlockSize);
            const auto range = TBlockRange64::WithLength(10, 1);
            const auto hosts = MakePrimaryHosts();
            for (const auto& key: {older, newer}) {
                map.RegisterInflightWrite(key, range);
                map.WriteFinished(key, range, hosts, hosts);
            }

            auto first = map.MakeFlushHint(1);
            UNIT_ASSERT_VALUES_EQUAL(3, first.GetAllHints().size());
            config.DisableHost(0);
            map.UpdateConfig(config);
            for (const auto& [route, hint]: first.GetAllHints()) {
                UNIT_ASSERT_VALUES_EQUAL(1, hint.Segments.size());
                if (fail && route.DestinationHostIndex == 0) {
                    map.FlushFinished(route, {}, {older});
                } else {
                    map.FlushFinished(route, {older}, {});
                }
            }
            UNIT_ASSERT(map.MakeFlushHint(1).Empty());
            config.EnableHost(0);
            map.UpdateConfig(config);
            if (fail) {
                auto retry = map.MakeFlushHint(1);
                UNIT_ASSERT_VALUES_EQUAL(1, retry.GetAllHints().size());
                const auto& [route, hint] = *retry.GetAllHints().begin();
                UNIT_ASSERT(route.DestinationHostIndex == 0);
                UNIT_ASSERT(hint.Segments.at(0).PBufferKey == older);
                map.FlushFinished(route, {older}, {});
            }
            auto next = map.MakeFlushHint(1);
            UNIT_ASSERT_VALUES_EQUAL(3, next.GetAllHints().size());
            for (const auto& [route, hint]: next.GetAllHints()) {
                Y_UNUSED(route);
                UNIT_ASSERT(hint.Segments.at(0).PBufferKey == newer);
            }
        }
    }

    Y_UNIT_TEST(ShouldReleaseEvacuatedHandoffAcrossGenerations)
    {
        const TPBufferKey older{.Generation = 7, .Lsn = 1};
        const TPBufferKey newer{.Generation = 8, .Lsn = 1};
        auto config = MakeTestVChunkConfig();
        TBlocksDirtyMap map(
            config,
            DefaultBlockSize,
            DefaultVChunkSize / DefaultBlockSize);
        const auto range = TBlockRange64::WithLength(10, 10);
        for (THostIndex h = 1; h <= 3; ++h) {
            map.RestorePBuffer(older, range, h);
            map.RestorePBuffer(newer, range, h);
        }
        auto first = map.MakeFlushHint(1);
        UNIT_ASSERT_VALUES_EQUAL(3, first.GetAllHints().size());
        for (const auto& [route, hint]: first.GetAllHints()) {
            UNIT_ASSERT(hint.Segments.at(0).PBufferKey == older);
            if (route.DestinationHostIndex != 0) {
                map.FlushFinished(route, {older}, {});
            }
        }
        config.EvacuateHost(0);
        map.UpdateConfig(config);
        // A late result for an evacuated destination is no longer relevant.
        map.FlushFinished(
            THostRoute{.SourceHostIndex = 1, .DestinationHostIndex = 0},
            {},
            {older});
        UNIT_ASSERT_VALUES_EQUAL(3, map.MakeEraseHint(1).GetAllHints().size());
        auto next = map.MakeFlushHint(1);
        UNIT_ASSERT(!next.Empty());
        for (const auto& [route, hint]: next.GetAllHints()) {
            UNIT_ASSERT(route.DestinationHostIndex != 0);
            UNIT_ASSERT(hint.Segments.at(0).PBufferKey == newer);
        }
    }

    Y_UNIT_TEST(ShouldOrderOverwritesAcrossGenerations)
    {
        const auto config = MakeTestVChunkConfig();
        TBlocksDirtyMap dirtyMap(
            config,
            DefaultBlockSize,
            DefaultVChunkSize / DefaultBlockSize);
        const TPBufferKey older{.Generation = 7, .Lsn = 1};
        const TPBufferKey newer{.Generation = 8, .Lsn = 1};
        const auto range = TBlockRange64::WithLength(10, 1);
        const auto hosts = MakePrimaryHosts();
        for (THostIndex host: hosts) {
            dirtyMap.RestorePBuffer(older, range, host);
        }

        auto first = dirtyMap.MakeFlushHint(1);
        UNIT_ASSERT_VALUES_EQUAL(3, first.GetAllHints().size());
        for (const auto& [route, hint]: first.GetAllHints()) {
            if (route.DestinationHostIndex != 2) {
                dirtyMap.FlushFinished(
                    route,
                    MakePBufferKeys(hint.Segments),
                    {});
            }
        }
        dirtyMap.RegisterInflightWrite(newer, range);
        dirtyMap.WriteFinished(newer, range, hosts, hosts);
        UNIT_ASSERT(dirtyMap.MakeFlushHint(1).Empty());
        UNIT_ASSERT(
            dirtyMap.MakeReadHint(range).RangeHints.at(0).PBufferKey == newer);

        // A read between failure and retry must not lose the last route.
        const THostRoute delayed{
            .SourceHostIndex = 2,
            .DestinationHostIndex = 2};
        dirtyMap.FlushFinished(delayed, {}, {older});
        dirtyMap.LockPBuffer(older);
        UNIT_ASSERT(dirtyMap.MakeFlushHint(1).Empty());
        dirtyMap.UnlockPBuffer(older);
        auto retry = dirtyMap.MakeFlushHint(1);
        UNIT_ASSERT_VALUES_EQUAL(1, retry.GetAllHints().size());
        for (const auto& [route, hint]: retry.GetAllHints()) {
            UNIT_ASSERT(hint.Segments.at(0).PBufferKey == older);
            dirtyMap.FlushFinished(route, {older}, {});
        }

        auto next = dirtyMap.MakeFlushHint(1);
        UNIT_ASSERT_VALUES_EQUAL(3, next.GetAllHints().size());
        for (const auto& [route, hint]: next.GetAllHints()) {
            UNIT_ASSERT(hint.Segments.at(0).PBufferKey == newer);
            dirtyMap.FlushFinished(route, {newer}, {});
        }
        UNIT_ASSERT(
            !dirtyMap.MakeReadHint(range).RangeHints.at(0).PBufferKey.Lsn);
        // A restart while a read pins the older record must see both writes.
        dirtyMap.LockPBuffer(older);
        UNIT_ASSERT(dirtyMap.MakeEraseHint(1).Empty());
        dirtyMap.UnlockPBuffer(older);
        TBlocksDirtyMap restarted(
            config,
            DefaultBlockSize,
            DefaultVChunkSize / DefaultBlockSize);
        for (THostIndex host: hosts) {
            restarted.RestorePBuffer(newer, range, host);
            restarted.RestorePBuffer(older, range, host);
        }
        UNIT_ASSERT(
            restarted.MakeReadHint(range).RangeHints.at(0).PBufferKey == newer);

        auto erase = dirtyMap.MakeEraseHint(1);
        UNIT_ASSERT_VALUES_EQUAL(3, erase.GetAllHints().size());
        for (const auto& [host, hint]: erase.GetAllHints()) {
            UNIT_ASSERT_VALUES_EQUAL(1, hint.Segments.size());
            UNIT_ASSERT(hint.Segments.at(0).PBufferKey == older);
            if (host != 2) {
                dirtyMap.EraseFinished(host, {older}, {});
            }
        }
        UNIT_ASSERT(dirtyMap.MakeEraseHint(1).Empty());
        dirtyMap.EraseFinished(2, {}, {older});
        auto retryErase = dirtyMap.MakeEraseHint(1);
        UNIT_ASSERT_VALUES_EQUAL(1, retryErase.GetAllHints().size());
        const auto& segments = retryErase.GetAllHints().at(2).Segments;
        UNIT_ASSERT_VALUES_EQUAL(1, segments.size());
        UNIT_ASSERT(segments.at(0).PBufferKey == older);
        dirtyMap.EraseFinished(2, {older}, {});

        UNIT_ASSERT(dirtyMap.GetSafeBarrierForErase() == newer);
        auto last = dirtyMap.MakeEraseHint(1);
        UNIT_ASSERT_VALUES_EQUAL(3, last.GetAllHints().size());
        for (const auto& [host, hint]: last.GetAllHints()) {
            UNIT_ASSERT(hint.Segments.at(0).PBufferKey == newer);
            dirtyMap.EraseFinished(host, {newer}, {});
        }
        UNIT_ASSERT_VALUES_EQUAL(0, dirtyMap.GetInflightCount());
        UNIT_ASSERT(
            !dirtyMap.MakeReadHint(range).RangeHints.at(0).PBufferKey.Lsn);
    }

    Y_UNIT_TEST(ShouldRestoreCompletePBuffer)
    {
        const auto vchunkConfig = MakeTestVChunkConfig();
        TBlocksDirtyMap dirtyMap(
            vchunkConfig,
            DefaultBlockSize,
            DefaultVChunkSize / DefaultBlockSize);

        dirtyMap.RestorePBuffer(
            MakeKey(123),
            TBlockRange64::WithLength(10, 10),
            THostIndex{0});
        dirtyMap.RestorePBuffer(
            MakeKey(123),
            TBlockRange64::WithLength(10, 10),
            THostIndex{1});
        dirtyMap.RestorePBuffer(
            MakeKey(123),
            TBlockRange64::WithLength(10, 10),
            THostIndex{2});

        // Flush hints should be generated when has quorum PBuffers.
        auto flushHint = dirtyMap.MakeFlushHint(1);
        UNIT_ASSERT_EQUAL(false, flushHint.Empty());

        UNIT_ASSERT_VALUES_EQUAL(
            "H0->H0:123[10..19];"
            "H1->H1:123[10..19];"
            "H2->H2:123[10..19];",
            flushHint.DebugPrint());
    }

    Y_UNIT_TEST(ShouldRestoreOverCompletePBuffer)
    {
        const auto vchunkConfig = MakeTestVChunkConfig();
        TBlocksDirtyMap dirtyMap(
            vchunkConfig,
            DefaultBlockSize,
            DefaultVChunkSize / DefaultBlockSize);

        // Block written to four PBuffers
        dirtyMap.RestorePBuffer(
            MakeKey(123),
            TBlockRange64::WithLength(10, 10),
            THostIndex{0});
        dirtyMap.RestorePBuffer(
            MakeKey(123),
            TBlockRange64::WithLength(10, 10),
            THostIndex{1});
        dirtyMap.RestorePBuffer(
            MakeKey(123),
            TBlockRange64::WithLength(10, 10),
            THostIndex{2});
        dirtyMap.RestorePBuffer(
            MakeKey(123),
            TBlockRange64::WithLength(10, 10),
            THostIndex{3});

        // Flush hints should be generated when has quorum PBuffers.
        auto flushHint = dirtyMap.MakeFlushHint(1);
        UNIT_ASSERT_EQUAL(false, flushHint.Empty());

        UNIT_ASSERT_VALUES_EQUAL(
            "H0->H0:123[10..19];"
            "H1->H1:123[10..19];"
            "H2->H2:123[10..19];",
            flushHint.DebugPrint());

        auto readHint =
            dirtyMap.MakeReadHint(TBlockRange64::WithLength(10, 10));
        UNIT_ASSERT_VALUES_EQUAL(
            "123{[H0,H1,H2,H3][10..19][0..9]};",
            readHint.DebugPrint());

        for (THostIndex h:
             {THostIndex{0}, THostIndex{1}, THostIndex{2}, THostIndex{3}})
        {
            auto counters = dirtyMap.GetPBufferCounters(h);
            UNIT_ASSERT_VALUES_EQUAL(1, counters.CurrentRecordsCount);
            UNIT_ASSERT_VALUES_EQUAL(40960, counters.CurrentBytesCount);
            UNIT_ASSERT_VALUES_EQUAL(1, counters.TotalRecordsCount);
            UNIT_ASSERT_VALUES_EQUAL(40960, counters.TotalBytesCount);
        }
    }

    Y_UNIT_TEST(ShouldFlushFromHandOff)
    {
        const auto vchunkConfig = MakeTestVChunkConfig();
        TBlocksDirtyMap dirtyMap(
            vchunkConfig,
            DefaultBlockSize,
            DefaultVChunkSize / DefaultBlockSize);

        // Block written to two primary PBuffers and one hand-off PBuffer
        dirtyMap.RestorePBuffer(
            MakeKey(123),
            TBlockRange64::WithLength(10, 10),
            THostIndex{1});
        dirtyMap.RestorePBuffer(
            MakeKey(123),
            TBlockRange64::WithLength(10, 10),
            THostIndex{2});
        dirtyMap.RestorePBuffer(
            MakeKey(123),
            TBlockRange64::WithLength(10, 10),
            THostIndex{3});

        // Flush hints should be generated when has quorum PBuffers.
        auto flushHint = dirtyMap.MakeFlushHint(1);
        UNIT_ASSERT_EQUAL(false, flushHint.Empty());

        UNIT_ASSERT_VALUES_EQUAL(
            "H1->H0:123[10..19];"
            "H1->H1:123[10..19];"
            "H2->H2:123[10..19];",
            flushHint.DebugPrint());

        auto readHint =
            dirtyMap.MakeReadHint(TBlockRange64::WithLength(10, 10));
        UNIT_ASSERT_VALUES_EQUAL(
            "123{[H1,H2,H3][10..19][0..9]};",
            readHint.DebugPrint());
    }

    Y_UNIT_TEST(ShouldReadFromDDiskIfRangeIsNotCoveredByInflightRange)
    {
        const auto vchunkConfig = MakeTestVChunkConfig();
        TBlocksDirtyMap dirtyMap(
            vchunkConfig,
            DefaultBlockSize,
            DefaultVChunkSize / DefaultBlockSize);

        dirtyMap.RegisterInflightWrite(
            MakeKey(123),
            TBlockRange64::WithLength(0, 100));
        dirtyMap.WriteFinished(
            MakeKey(123),
            TBlockRange64::WithLength(0, 100),
            MakePrimaryHosts(),
            MakePrimaryHosts());

        auto flushHint = dirtyMap.MakeFlushHint(1);
        UNIT_ASSERT_VALUES_EQUAL(
            "H0->H0:123[0..99];"
            "H1->H1:123[0..99];"
            "H2->H2:123[0..99];",
            flushHint.DebugPrint());

        dirtyMap.FlushFinished(
            THostRoute{.SourceHostIndex = 0, .DestinationHostIndex = 0},
            {MakeKey(123)},
            {});
        dirtyMap.FlushFinished(
            THostRoute{.SourceHostIndex = 1, .DestinationHostIndex = 1},
            {MakeKey(123)},
            {});
        dirtyMap.FlushFinished(
            THostRoute{.SourceHostIndex = 2, .DestinationHostIndex = 2},
            {MakeKey(123)},
            {});

        auto eraseHints = dirtyMap.MakeEraseHint(1);
        UNIT_ASSERT_VALUES_EQUAL(
            "H0:1:123;"
            "H1:1:123;"
            "H2:1:123;",
            eraseHints.DebugPrint());

        dirtyMap.EraseFinished(THostIndex{0}, {MakeKey(123)}, {});

        dirtyMap.RegisterInflightWrite(
            MakeKey(124),
            TBlockRange64::WithLength(10, 10));
        dirtyMap.WriteFinished(
            MakeKey(124),
            TBlockRange64::WithLength(10, 10),
            MakePrimaryHosts(),
            MakePrimaryHosts());

        // lsn 123 is post-flush (FromDDisk) over [0..99]; lsn 124 is in
        // PBuffer over [10..19]. The read should be split into three hints:
        // DDisk(lsn=123) for [0..9] and [20..99], PBuffer(lsn=124) for the
        // overlapped [10..19]. Reading the whole range from DDisk would
        // return stale data for [10..19].
        auto readHint =
            dirtyMap.MakeReadHint(TBlockRange64::WithLength(0, 100));
        UNIT_ASSERT_VALUES_EQUAL(
            "0{[H0,H1,H2][0..9][0..9]};"
            "124{[H0,H1,H2][10..19][10..19]};"
            "0{[H0,H1,H2][20..99][20..99]};",
            readHint.DebugPrint());
    }

    Y_UNIT_TEST(ReadShouldWaitPBufferRestore)
    {
        const auto vchunkConfig = MakeTestVChunkConfig();
        TBlocksDirtyMap dirtyMap(
            vchunkConfig,
            DefaultBlockSize,
            DefaultVChunkSize / DefaultBlockSize);

        dirtyMap.RestorePBuffer(
            MakeKey(123),
            TBlockRange64::WithLength(10, 10),
            THostIndex{0});
        auto readHint1 =
            dirtyMap.MakeReadHint(TBlockRange64::WithLength(10, 10));
        UNIT_ASSERT_VALUES_EQUAL("WaitReady:NotReady", readHint1.DebugPrint());
        UNIT_ASSERT_VALUES_EQUAL(false, readHint1.WaitReady.IsReady());

        dirtyMap.RestorePBuffer(
            MakeKey(123),
            TBlockRange64::WithLength(10, 10),
            THostIndex{1});
        auto readHint2 =
            dirtyMap.MakeReadHint(TBlockRange64::WithLength(10, 10));
        UNIT_ASSERT_VALUES_EQUAL("WaitReady:NotReady", readHint2.DebugPrint());
        UNIT_ASSERT_VALUES_EQUAL(false, readHint2.WaitReady.IsReady());

        dirtyMap.RestorePBuffer(
            MakeKey(123),
            TBlockRange64::WithLength(10, 10),
            THostIndex{2});
        auto readHint3 =
            dirtyMap.MakeReadHint(TBlockRange64::WithLength(10, 10));
        UNIT_ASSERT_VALUES_EQUAL(
            "123{[H0,H1,H2][10..19][0..9]};",
            readHint3.DebugPrint());

        UNIT_ASSERT_VALUES_EQUAL(true, readHint1.WaitReady.IsReady());
        UNIT_ASSERT_VALUES_EQUAL(true, readHint2.WaitReady.IsReady());
    }

    Y_UNIT_TEST(ShouldReadHintsTwoSequentialNonOverlappingInflightRanges)
    {
        const auto vchunkConfig = MakeTestVChunkConfig();
        TBlocksDirtyMap dirtyMap(
            vchunkConfig,
            DefaultBlockSize,
            DefaultVChunkSize / DefaultBlockSize);

        dirtyMap.RegisterInflightWrite(
            MakeKey(100),
            TBlockRange64::WithLength(10, 10));
        dirtyMap.WriteFinished(
            MakeKey(100),
            TBlockRange64::WithLength(10, 10),
            MakePrimaryHosts(),
            MakePrimaryHosts());

        dirtyMap.RegisterInflightWrite(
            MakeKey(200),
            TBlockRange64::WithLength(30, 10));
        dirtyMap.WriteFinished(
            MakeKey(200),
            TBlockRange64::WithLength(30, 10),
            MakePrimaryHosts(),
            MakePrimaryHosts());

        auto readHint = dirtyMap.MakeReadHint(TBlockRange64::WithLength(0, 50));

        UNIT_ASSERT_VALUES_EQUAL(5, readHint.RangeHints.size());
        UNIT_ASSERT_VALUES_EQUAL(
            "0{[H0,H1,H2][0..9][0..9]};"
            "100{[H0,H1,H2][10..19][10..19]};"
            "0{[H0,H1,H2][20..29][20..29]};"
            "200{[H0,H1,H2][30..39][30..39]};"
            "0{[H0,H1,H2][40..49][40..49]};",
            readHint.DebugPrint());
    }

    Y_UNIT_TEST(ShouldReadHintsTwoFullyOverlappingInflightRanges)
    {
        const auto vchunkConfig = MakeTestVChunkConfig();
        TBlocksDirtyMap dirtyMap(
            vchunkConfig,
            DefaultBlockSize,
            DefaultVChunkSize / DefaultBlockSize);

        dirtyMap.RegisterInflightWrite(
            MakeKey(100),
            TBlockRange64::WithLength(10, 41));
        dirtyMap.WriteFinished(
            MakeKey(100),
            TBlockRange64::WithLength(10, 41),
            MakePrimaryHosts(),
            MakePrimaryHosts());

        dirtyMap.RegisterInflightWrite(
            MakeKey(200),
            TBlockRange64::WithLength(20, 11));
        dirtyMap.WriteFinished(
            MakeKey(200),
            TBlockRange64::WithLength(20, 11),
            MakePrimaryHosts(),
            MakePrimaryHosts());

        auto readHint =
            dirtyMap.MakeReadHint(TBlockRange64::WithLength(10, 41));

        UNIT_ASSERT_VALUES_EQUAL(3, readHint.RangeHints.size());
        UNIT_ASSERT_VALUES_EQUAL(
            "100{[H0,H1,H2][10..19][0..9]};"
            "200{[H0,H1,H2][20..30][10..20]};"
            "100{[H0,H1,H2][31..50][21..40]};",
            readHint.DebugPrint());

        dirtyMap.RegisterInflightWrite(
            MakeKey(300),
            TBlockRange64::WithLength(0, 50));
        dirtyMap.WriteFinished(
            MakeKey(300),
            TBlockRange64::WithLength(0, 50),
            MakePrimaryHosts(),
            MakePrimaryHosts());
        readHint = dirtyMap.MakeReadHint(TBlockRange64::WithLength(5, 40));

        UNIT_ASSERT_VALUES_EQUAL(1, readHint.RangeHints.size());
        UNIT_ASSERT_VALUES_EQUAL(
            "300{[H0,H1,H2][5..44][0..39]};",
            readHint.DebugPrint());
    }

    Y_UNIT_TEST(ShouldReadHintsTwoPartiallyOverlappingInflightRanges)
    {
        const auto vchunkConfig = MakeTestVChunkConfig();
        TBlocksDirtyMap dirtyMap(
            vchunkConfig,
            DefaultBlockSize,
            DefaultVChunkSize / DefaultBlockSize);

        dirtyMap.RegisterInflightWrite(
            MakeKey(100),
            TBlockRange64::WithLength(10, 21));
        dirtyMap.WriteFinished(
            MakeKey(100),
            TBlockRange64::WithLength(10, 21),
            MakePrimaryHosts(),
            MakePrimaryHosts());

        dirtyMap.RegisterInflightWrite(
            MakeKey(200),
            TBlockRange64::WithLength(25, 21));
        dirtyMap.WriteFinished(
            MakeKey(200),
            TBlockRange64::WithLength(25, 21),
            MakePrimaryHosts(),
            MakePrimaryHosts());

        auto readHint =
            dirtyMap.MakeReadHint(TBlockRange64::WithLength(10, 36));

        UNIT_ASSERT_VALUES_EQUAL(2, readHint.RangeHints.size());
        UNIT_ASSERT_VALUES_EQUAL(
            "100{[H0,H1,H2][10..24][0..14]};"
            "200{[H0,H1,H2][25..45][15..35]};",
            readHint.DebugPrint());
    }

    Y_UNIT_TEST(ShouldReadHintsThreeOverlappingInflightRanges)
    {
        const auto vchunkConfig = MakeTestVChunkConfig();
        TBlocksDirtyMap dirtyMap(
            vchunkConfig,
            DefaultBlockSize,
            DefaultVChunkSize / DefaultBlockSize);

        dirtyMap.RegisterInflightWrite(
            MakeKey(100),
            TBlockRange64::WithLength(10, 41));
        dirtyMap.WriteFinished(
            MakeKey(100),
            TBlockRange64::WithLength(10, 41),
            MakePrimaryHosts(),
            MakePrimaryHosts());

        dirtyMap.RegisterInflightWrite(
            MakeKey(150),
            TBlockRange64::WithLength(20, 21));
        dirtyMap.WriteFinished(
            MakeKey(150),
            TBlockRange64::WithLength(20, 21),
            MakePrimaryHosts(),
            MakePrimaryHosts());

        dirtyMap.RegisterInflightWrite(
            MakeKey(200),
            TBlockRange64::WithLength(30, 6));
        dirtyMap.WriteFinished(
            MakeKey(200),
            TBlockRange64::WithLength(30, 6),
            MakePrimaryHosts(),
            MakePrimaryHosts());

        auto readHint =
            dirtyMap.MakeReadHint(TBlockRange64::WithLength(10, 41));

        UNIT_ASSERT_VALUES_EQUAL(5, readHint.RangeHints.size());
        UNIT_ASSERT_VALUES_EQUAL(
            "100{[H0,H1,H2][10..19][0..9]};"
            "150{[H0,H1,H2][20..29][10..19]};"
            "200{[H0,H1,H2][30..35][20..25]};"
            "150{[H0,H1,H2][36..40][26..30]};"
            "100{[H0,H1,H2][41..50][31..40]};",
            readHint.DebugPrint());
    }

    Y_UNIT_TEST(ShouldReadHintsRangeWithEdgesOfRequest)
    {
        const auto vchunkConfig = MakeTestVChunkConfig();
        TBlocksDirtyMap dirtyMap(
            vchunkConfig,
            DefaultBlockSize,
            DefaultVChunkSize / DefaultBlockSize);

        dirtyMap.RegisterInflightWrite(
            MakeKey(100),
            TBlockRange64::WithLength(10, 10));
        dirtyMap.WriteFinished(
            MakeKey(100),
            TBlockRange64::WithLength(10, 10),
            MakePrimaryHosts(),
            MakePrimaryHosts());

        auto readHint =
            dirtyMap.MakeReadHint(TBlockRange64::WithLength(10, 10));

        UNIT_ASSERT_VALUES_EQUAL(1, readHint.RangeHints.size());
        UNIT_ASSERT_VALUES_EQUAL(
            "100{[H0,H1,H2][10..19][0..9]};",
            readHint.DebugPrint());
    }

    Y_UNIT_TEST(ShouldReadHintsRangeWithSameStart)
    {
        const auto vchunkConfig = MakeTestVChunkConfig();
        TBlocksDirtyMap dirtyMap(
            vchunkConfig,
            DefaultBlockSize,
            DefaultVChunkSize / DefaultBlockSize);

        dirtyMap.RegisterInflightWrite(
            MakeKey(100),
            TBlockRange64::WithLength(10, 100));
        dirtyMap.WriteFinished(
            MakeKey(100),
            TBlockRange64::WithLength(10, 100),
            MakePrimaryHosts(),
            MakePrimaryHosts());

        dirtyMap.RegisterInflightWrite(
            MakeKey(200),
            TBlockRange64::WithLength(10, 40));
        dirtyMap.WriteFinished(
            MakeKey(200),
            TBlockRange64::WithLength(10, 40),
            MakePrimaryHosts(),
            MakePrimaryHosts());

        auto readHint =
            dirtyMap.MakeReadHint(TBlockRange64::WithLength(0, 100));

        UNIT_ASSERT_VALUES_EQUAL(3, readHint.RangeHints.size());
        UNIT_ASSERT_VALUES_EQUAL(
            "0{[H0,H1,H2][0..9][0..9]};"
            "200{[H0,H1,H2][10..49][10..49]};"
            "100{[H0,H1,H2][50..99][50..99]};",
            readHint.DebugPrint());
    }

    Y_UNIT_TEST(ShouldReadHintsManyConsecutiveRanges)
    {
        const auto vchunkConfig = MakeTestVChunkConfig();
        TBlocksDirtyMap dirtyMap(
            vchunkConfig,
            DefaultBlockSize,
            DefaultVChunkSize / DefaultBlockSize);

        const int lsnsCount = 100;
        for (int i = 1; i <= lsnsCount; ++i) {
            dirtyMap.RegisterInflightWrite(
                MakeKey(i),
                TBlockRange64::WithLength(i, 1));
            dirtyMap.WriteFinished(
                MakeKey(i),
                TBlockRange64::WithLength(i, 1),
                MakePrimaryHosts(),
                MakePrimaryHosts());
        }

        auto readHint =
            dirtyMap.MakeReadHint(TBlockRange64::WithLength(0, lsnsCount + 1));

        UNIT_ASSERT_VALUES_EQUAL(lsnsCount + 1, readHint.RangeHints.size());

        for (size_t i = 0; i < readHint.RangeHints.size(); ++i) {
            UNIT_ASSERT_VALUES_EQUAL(i, readHint.RangeHints[i].PBufferKey.Lsn);
            UNIT_ASSERT_VALUES_EQUAL(
                i,
                readHint.RangeHints[i].RequestRelativeRange.Start);
            UNIT_ASSERT_VALUES_EQUAL(
                i,
                readHint.RangeHints[i].RequestRelativeRange.End);
            UNIT_ASSERT_VALUES_EQUAL(
                i,
                readHint.RangeHints[i].VChunkRange.Start);
            UNIT_ASSERT_VALUES_EQUAL(i, readHint.RangeHints[i].VChunkRange.End);
        }
    }

    Y_UNIT_TEST(ShouldReadHintsStaircaseWithOverlappedRanges)
    {
        const auto vchunkConfig = MakeTestVChunkConfig();
        TBlocksDirtyMap dirtyMap(
            vchunkConfig,
            DefaultBlockSize,
            DefaultVChunkSize / DefaultBlockSize);

        dirtyMap.RegisterInflightWrite(
            MakeKey(100),
            TBlockRange64::WithLength(10, 21));
        dirtyMap.WriteFinished(
            MakeKey(100),
            TBlockRange64::WithLength(10, 21),
            MakePrimaryHosts(),
            MakePrimaryHosts());

        dirtyMap.RegisterInflightWrite(
            MakeKey(200),
            TBlockRange64::WithLength(25, 21));
        dirtyMap.WriteFinished(
            MakeKey(200),
            TBlockRange64::WithLength(25, 21),
            MakePrimaryHosts(),
            MakePrimaryHosts());

        dirtyMap.RegisterInflightWrite(
            MakeKey(300),
            TBlockRange64::WithLength(40, 21));
        dirtyMap.WriteFinished(
            MakeKey(300),
            TBlockRange64::WithLength(40, 21),
            MakePrimaryHosts(),
            MakePrimaryHosts());

        auto readHint =
            dirtyMap.MakeReadHint(TBlockRange64::WithLength(10, 51));

        UNIT_ASSERT_VALUES_EQUAL(3, readHint.RangeHints.size());
        UNIT_ASSERT_VALUES_EQUAL(
            "100{[H0,H1,H2][10..24][0..14]};"
            "200{[H0,H1,H2][25..39][15..29]};"
            "300{[H0,H1,H2][40..60][30..50]};",
            readHint.DebugPrint());
    }

    Y_UNIT_TEST(ShouldReadHintsFewRangesInsideOfDDiskData)
    {
        const auto vchunkConfig = MakeTestVChunkConfig();
        TBlocksDirtyMap dirtyMap(
            vchunkConfig,
            DefaultBlockSize,
            DefaultVChunkSize / DefaultBlockSize);

        dirtyMap.RegisterInflightWrite(
            MakeKey(100),
            TBlockRange64::WithLength(10, 6));
        dirtyMap.WriteFinished(
            MakeKey(100),
            TBlockRange64::WithLength(10, 6),
            MakePrimaryHosts(),
            MakePrimaryHosts());

        dirtyMap.RegisterInflightWrite(
            MakeKey(200),
            TBlockRange64::WithLength(25, 6));
        dirtyMap.WriteFinished(
            MakeKey(200),
            TBlockRange64::WithLength(25, 6),
            MakePrimaryHosts(),
            MakePrimaryHosts());

        dirtyMap.RegisterInflightWrite(
            MakeKey(300),
            TBlockRange64::WithLength(45, 6));
        dirtyMap.WriteFinished(
            MakeKey(300),
            TBlockRange64::WithLength(45, 6),
            MakePrimaryHosts(),
            MakePrimaryHosts());

        auto readHint = dirtyMap.MakeReadHint(TBlockRange64::WithLength(0, 61));

        UNIT_ASSERT_VALUES_EQUAL(7, readHint.RangeHints.size());
        UNIT_ASSERT_VALUES_EQUAL(
            "0{[H0,H1,H2][0..9][0..9]};"
            "100{[H0,H1,H2][10..15][10..15]};"
            "0{[H0,H1,H2][16..24][16..24]};"
            "200{[H0,H1,H2][25..30][25..30]};"
            "0{[H0,H1,H2][31..44][31..44]};"
            "300{[H0,H1,H2][45..50][45..50]};"
            "0{[H0,H1,H2][51..60][51..60]};",
            readHint.DebugPrint());
    }

    Y_UNIT_TEST(ShouldReadHintsFewBiggerLsnsInsideOfOneSmaller)
    {
        const auto vchunkConfig = MakeTestVChunkConfig();
        TBlocksDirtyMap dirtyMap(
            vchunkConfig,
            DefaultBlockSize,
            DefaultVChunkSize / DefaultBlockSize);

        dirtyMap.RegisterInflightWrite(
            MakeKey(100),
            TBlockRange64::WithLength(10, 91));
        dirtyMap.WriteFinished(
            MakeKey(100),
            TBlockRange64::WithLength(10, 91),
            MakePrimaryHosts(),
            MakePrimaryHosts());

        dirtyMap.RegisterInflightWrite(
            MakeKey(200),
            TBlockRange64::WithLength(20, 6));
        dirtyMap.WriteFinished(
            MakeKey(200),
            TBlockRange64::WithLength(20, 6),
            MakePrimaryHosts(),
            MakePrimaryHosts());

        dirtyMap.RegisterInflightWrite(
            MakeKey(300),
            TBlockRange64::WithLength(40, 6));
        dirtyMap.WriteFinished(
            MakeKey(300),
            TBlockRange64::WithLength(40, 6),
            MakePrimaryHosts(),
            MakePrimaryHosts());

        dirtyMap.RegisterInflightWrite(
            MakeKey(400),
            TBlockRange64::WithLength(70, 6));
        dirtyMap.WriteFinished(
            MakeKey(400),
            TBlockRange64::WithLength(70, 6),
            MakePrimaryHosts(),
            MakePrimaryHosts());

        auto readHint =
            dirtyMap.MakeReadHint(TBlockRange64::WithLength(10, 91));

        UNIT_ASSERT_VALUES_EQUAL(7, readHint.RangeHints.size());
        UNIT_ASSERT_VALUES_EQUAL(
            "100{[H0,H1,H2][10..19][0..9]};"
            "200{[H0,H1,H2][20..25][10..15]};"
            "100{[H0,H1,H2][26..39][16..29]};"
            "300{[H0,H1,H2][40..45][30..35]};"
            "100{[H0,H1,H2][46..69][36..59]};"
            "400{[H0,H1,H2][70..75][60..65]};"
            "100{[H0,H1,H2][76..100][66..90]};",
            readHint.DebugPrint());
    }

    Y_UNIT_TEST(ShouldReadHintsReturnDDiskWhenNoQuorum)
    {
        const auto vchunkConfig = MakeTestVChunkConfig();
        TBlocksDirtyMap dirtyMap(
            vchunkConfig,
            DefaultBlockSize,
            DefaultVChunkSize / DefaultBlockSize);

        auto inflightCounterBeforeWrite = dirtyMap.GetInflightCount();
        dirtyMap.RegisterInflightWrite(
            MakeKey(100),
            TBlockRange64::WithLength(10, 41));
        dirtyMap.WriteFinished(
            MakeKey(100),
            TBlockRange64::WithLength(10, 41),
            MakePrimaryHosts(),
            MakeHostMask(true, true, false, false, false));

        // write result with no quorum is skipped
        UNIT_ASSERT_VALUES_EQUAL(
            inflightCounterBeforeWrite,
            dirtyMap.GetInflightCount());

        auto readHint =
            dirtyMap.MakeReadHint(TBlockRange64::WithLength(10, 41));

        UNIT_ASSERT_VALUES_EQUAL(1, readHint.RangeHints.size());
        UNIT_ASSERT_VALUES_EQUAL(
            "0{[H0,H1,H2][10..50][0..40]};",
            readHint.DebugPrint());

        dirtyMap.RegisterInflightWrite(
            MakeKey(200),
            TBlockRange64::WithLength(10, 41));
        dirtyMap.WriteFinished(
            MakeKey(200),
            TBlockRange64::WithLength(10, 41),
            MakePrimaryHosts(),
            MakeHostMask(true, true, true, false, false));
        auto readHint1 =
            dirtyMap.MakeReadHint(TBlockRange64::WithLength(10, 41));
        UNIT_ASSERT_VALUES_EQUAL(1, readHint1.RangeHints.size());
        UNIT_ASSERT_VALUES_EQUAL(
            "200{[H0,H1,H2][10..50][0..40]};",
            readHint1.DebugPrint());
    }

    Y_UNIT_TEST(ShouldReadFromDDiskDuringPendingWrite)
    {
        const auto vchunkConfig = MakeTestVChunkConfig();
        TBlocksDirtyMap dirtyMap(
            vchunkConfig,
            DefaultBlockSize,
            DefaultVChunkSize / DefaultBlockSize);

        // Register a pending write (no PBuffer acknowledgement yet).
        dirtyMap.RegisterInflightWrite(
            MakeKey(123),
            TBlockRange64::WithLength(10, 10));

        // A read during pending write should see DDisk data (Lsn=0),
        // not the unacknowledged PBuffer data.
        auto readHint =
            dirtyMap.MakeReadHint(TBlockRange64::WithLength(10, 10));
        UNIT_ASSERT_VALUES_EQUAL(
            "0{[H0,H1,H2][10..19][0..9]};",
            readHint.DebugPrint());
        UNIT_ASSERT_VALUES_EQUAL(1, dirtyMap.GetInflightCount());

        // Complete the write. Now reads should see PBuffer data.
        dirtyMap.WriteFinished(
            MakeKey(123),
            TBlockRange64::WithLength(10, 10),
            MakePrimaryHosts(),
            MakePrimaryHosts());

        readHint = dirtyMap.MakeReadHint(TBlockRange64::WithLength(10, 10));
        UNIT_ASSERT_VALUES_EQUAL(
            "123{[H0,H1,H2][10..19][0..9]};",
            readHint.DebugPrint());
    }

    Y_UNIT_TEST(ShouldReadFromPBufferDuringPendingWriteWithExistingInflight)
    {
        const auto vchunkConfig = MakeTestVChunkConfig();
        TBlocksDirtyMap dirtyMap(
            vchunkConfig,
            DefaultBlockSize,
            DefaultVChunkSize / DefaultBlockSize);

        // First write completes normally.
        dirtyMap.RegisterInflightWrite(
            MakeKey(100),
            TBlockRange64::WithLength(10, 10));
        dirtyMap.WriteFinished(
            MakeKey(100),
            TBlockRange64::WithLength(10, 10),
            MakePrimaryHosts(),
            MakePrimaryHosts());

        // Second write overlaps and is pending.
        dirtyMap.RegisterInflightWrite(
            MakeKey(200),
            TBlockRange64::WithLength(10, 10));

        // Actually, the pending write (Lsn=200) overlaps the completed one
        // (Lsn=100) — the latest Lsn wins, and since Lsn 200 is in
        // PBufferPendingWrite state, it returns PBuffer read.
        auto readHint =
            dirtyMap.MakeReadHint(TBlockRange64::WithLength(10, 10));
        UNIT_ASSERT_VALUES_EQUAL(
            "100{[H0,H1,H2][10..19][0..9]};",
            readHint.DebugPrint());

        // Complete the second write.
        dirtyMap.WriteFinished(
            MakeKey(200),
            TBlockRange64::WithLength(10, 10),
            MakePrimaryHosts(),
            MakePrimaryHosts());

        readHint = dirtyMap.MakeReadHint(TBlockRange64::WithLength(10, 10));
        UNIT_ASSERT_VALUES_EQUAL(
            "200{[H0,H1,H2][10..19][0..9]};",
            readHint.DebugPrint());
    }

    Y_UNIT_TEST(ShouldEraseDisabledHostsAutomatically)
    {
        auto vchunkConfig = MakeTestVChunkConfig();
        TBlocksDirtyMap dirtyMap(
            vchunkConfig,
            DefaultBlockSize,
            DefaultVChunkSize / DefaultBlockSize);

        const THostMask requested = MakePrimaryHosts();
        const THostMask confirmed = MakePrimaryHosts();

        dirtyMap.RegisterInflightWrite(
            MakeKey(123),
            TBlockRange64::WithLength(10, 10));
        dirtyMap.WriteFinished(
            MakeKey(123),
            TBlockRange64::WithLength(10, 10),
            requested,
            confirmed);

        // Flush all hosts.
        auto flushHint = dirtyMap.MakeFlushHint(1);
        for (const auto& [route, hint]: flushHint.GetAllHints()) {
            dirtyMap.FlushFinished(route, MakePBufferKeys(hint.Segments), {});
        }

        // Disable host 0 before erase.
        vchunkConfig.DisableHost(0);
        dirtyMap.UpdateConfig(vchunkConfig);

        // Erase hints should only include enabled hosts.
        auto eraseHints = dirtyMap.MakeEraseHint(1);
        UNIT_ASSERT_VALUES_EQUAL(
            "H1:1:123;"
            "H2:1:123;",
            eraseHints.DebugPrint());

        // Finish erasing on enabled hosts.
        for (const auto& [host, hint]: eraseHints.GetAllHints()) {
            dirtyMap.EraseFinished(host, MakePBufferKeys(hint.Segments), {});
        }

        // The disabled host's erase was auto-confirmed, so inflight should be
        // clear.
        UNIT_ASSERT_VALUES_EQUAL(0, dirtyMap.GetInflightCount());
    }

    Y_UNIT_TEST(ShouldHandleSafeBarrierWithPendingWrite)
    {
        const auto vchunkConfig = MakeTestVChunkConfig();
        TBlocksDirtyMap dirtyMap(
            vchunkConfig,
            DefaultBlockSize,
            DefaultVChunkSize / DefaultBlockSize);

        // No writes yet — no barrier.
        UNIT_ASSERT(!dirtyMap.GetSafeBarrierForErase().has_value());

        // Pending write holds the barrier from the moment of registration.
        dirtyMap.RegisterInflightWrite(
            MakeKey(100),
            TBlockRange64::WithLength(10, 10));
        UNIT_ASSERT_VALUES_EQUAL(100, dirtyMap.GetSafeBarrierForErase()->Lsn);

        // Second pending write — barrier stays at 100.
        dirtyMap.RegisterInflightWrite(
            MakeKey(200),
            TBlockRange64::WithLength(20, 10));
        UNIT_ASSERT_VALUES_EQUAL(100, dirtyMap.GetSafeBarrierForErase()->Lsn);

        // Completing write 100 with sub-quorum drops it.
        dirtyMap.WriteFinished(
            MakeKey(100),
            TBlockRange64::WithLength(10, 10),
            MakePrimaryHosts(),
            MakeHostMask(true, true, false, false, false));
        UNIT_ASSERT_VALUES_EQUAL(200, dirtyMap.GetSafeBarrierForErase()->Lsn);

        // Completing write 200 with quorum keeps it until erased.
        dirtyMap.WriteFinished(
            MakeKey(200),
            TBlockRange64::WithLength(20, 10),
            MakePrimaryHosts(),
            MakePrimaryHosts());
        UNIT_ASSERT_VALUES_EQUAL(200, dirtyMap.GetSafeBarrierForErase()->Lsn);
    }

    Y_UNIT_TEST(ShouldCleanupInflightWhenHostEvacuatedDuringFlush)
    {
        auto vchunkConfig = MakeTestVChunkConfig();
        TBlocksDirtyMap dirtyMap(
            vchunkConfig,
            DefaultBlockSize,
            DefaultVChunkSize / DefaultBlockSize);

        const THostMask requested = MakePrimaryHosts();
        const THostMask confirmed = MakePrimaryHosts();

        dirtyMap.RegisterInflightWrite(
            MakeKey(123),
            TBlockRange64::WithLength(10, 10));
        dirtyMap.WriteFinished(
            MakeKey(123),
            TBlockRange64::WithLength(10, 10),
            requested,
            confirmed);

        UNIT_ASSERT_VALUES_EQUAL(1, dirtyMap.GetInflightCount());

        // Flush all hosts.
        auto flushHint = dirtyMap.MakeFlushHint(1);
        UNIT_ASSERT_EQUAL(false, flushHint.Empty());

        // Confirm flush on hosts 0 and 2 only (leave host 1 pending).
        dirtyMap.FlushFinished(
            THostRoute{.SourceHostIndex = 0, .DestinationHostIndex = 0},
            {MakeKey(123)},
            {});
        dirtyMap.FlushFinished(
            THostRoute{.SourceHostIndex = 2, .DestinationHostIndex = 2},
            {MakeKey(123)},
            {});

        // Host 1 bytes are still accounted.
        UNIT_ASSERT_VALUES_EQUAL(
            40960,
            dirtyMap.GetPBufferCounters(THostIndex{1}).CurrentBytesCount);

        // Evacuate host 1 — this promotes host 3 as replacement.
        // DDisk set changes from {0,1,2} to {0,2,3}, making host 1 "removed".
        vchunkConfig.EvacuateHost(1);
        dirtyMap.UpdateConfig(vchunkConfig);

        // Host 1 bytes should be released by RemoveHosts.
        UNIT_ASSERT_VALUES_EQUAL(
            0,
            dirtyMap.GetPBufferCounters(THostIndex{1}).CurrentBytesCount);

        // Flush should have completed (FlushDesired became {0,2} which equals
        // FlushConfirmed), erase should now be possible.
        auto eraseHints = dirtyMap.MakeEraseHint(1);
        UNIT_ASSERT_VALUES_EQUAL(false, eraseHints.Empty());

        // Erase should only cover hosts that still have write data (0 and 2).
        UNIT_ASSERT_VALUES_EQUAL("H0:1:123;H2:1:123;", eraseHints.DebugPrint());
        for (const auto& [host, hint]: eraseHints.GetAllHints()) {
            dirtyMap.EraseFinished(host, MakePBufferKeys(hint.Segments), {});
        }

        // Inflight should be fully cleaned up.
        UNIT_ASSERT_VALUES_EQUAL(0, dirtyMap.GetInflightCount());
    }

    Y_UNIT_TEST(ShouldCleanupInflightWhenHostEvacuatedDuringErase)
    {
        auto vchunkConfig = MakeTestVChunkConfig();
        TBlocksDirtyMap dirtyMap(
            vchunkConfig,
            DefaultBlockSize,
            DefaultVChunkSize / DefaultBlockSize);

        const THostMask requested = MakePrimaryHosts();
        const THostMask confirmed = MakePrimaryHosts();

        dirtyMap.RegisterInflightWrite(
            MakeKey(123),
            TBlockRange64::WithLength(10, 10));
        dirtyMap.WriteFinished(
            MakeKey(123),
            TBlockRange64::WithLength(10, 10),
            requested,
            confirmed);

        // Flush all hosts.
        auto flushHint = dirtyMap.MakeFlushHint(1);
        UNIT_ASSERT_VALUES_EQUAL(
            "H0->H0:123[10..19];"
            "H1->H1:123[10..19];"
            "H2->H2:123[10..19];",
            flushHint.DebugPrint());
        for (const auto& [route, hint]: flushHint.GetAllHints()) {
            dirtyMap.FlushFinished(route, MakePBufferKeys(hint.Segments), {});
        }

        // Get erase hints and finish erase on hosts 0 and 2 only.
        auto eraseHints = dirtyMap.MakeEraseHint(1);
        UNIT_ASSERT_VALUES_EQUAL(
            "H0:1:123;"
            "H1:1:123;"
            "H2:1:123;",
            eraseHints.DebugPrint());
        dirtyMap.EraseFinished(THostIndex{0}, {MakeKey(123)}, {});
        dirtyMap.EraseFinished(THostIndex{2}, {MakeKey(123)}, {});

        // Inflight item still present — host 1 erase pending.
        UNIT_ASSERT_VALUES_EQUAL(1, dirtyMap.GetInflightCount());

        // Evacuate host 1 — RemoveHosts completes the erase.
        vchunkConfig.EvacuateHost(1);
        dirtyMap.UpdateConfig(vchunkConfig);

        // The inflight item should be fully erased and removed from the map.
        UNIT_ASSERT_VALUES_EQUAL(0, dirtyMap.GetInflightCount());
    }

    Y_UNIT_TEST(ShouldReleasePBufferCountersOnHostEvacuation)
    {
        auto vchunkConfig = MakeTestVChunkConfig();
        TBlocksDirtyMap dirtyMap(
            vchunkConfig,
            DefaultBlockSize,
            DefaultVChunkSize / DefaultBlockSize);

        const THostMask requested = MakePrimaryHosts();
        const THostMask confirmed = MakePrimaryHosts();

        dirtyMap.RegisterInflightWrite(
            MakeKey(123),
            TBlockRange64::WithLength(10, 10));
        dirtyMap.WriteFinished(
            MakeKey(123),
            TBlockRange64::WithLength(10, 10),
            requested,
            confirmed);

        // Verify all 3 primary hosts have byte counters.
        for (THostIndex h: MakePrimaryHosts()) {
            auto counters = dirtyMap.GetPBufferCounters(h);
            UNIT_ASSERT_VALUES_EQUAL(40960, counters.CurrentBytesCount);
        }

        // Evacuate host 2 — host 3 gets promoted; DDisk set becomes {0,1,3}.
        vchunkConfig.EvacuateHost(2);
        dirtyMap.UpdateConfig(vchunkConfig);

        // Host 2 byte counter should be released.
        UNIT_ASSERT_VALUES_EQUAL(
            0,
            dirtyMap.GetPBufferCounters(THostIndex{2}).CurrentBytesCount);

        // Hosts 0 and 1 should be unchanged.
        UNIT_ASSERT_VALUES_EQUAL(
            40960,
            dirtyMap.GetPBufferCounters(THostIndex{0}).CurrentBytesCount);
        UNIT_ASSERT_VALUES_EQUAL(
            40960,
            dirtyMap.GetPBufferCounters(THostIndex{1}).CurrentBytesCount);

        // Total bytes should remain as historical record.
        UNIT_ASSERT_VALUES_EQUAL(
            40960,
            dirtyMap.GetPBufferCounters(THostIndex{2}).TotalBytesCount);
    }

    Y_UNIT_TEST(ShouldIgnoreOutdatedFlushResponseAfterInflightRemoved)
    {
        const auto vchunkConfig = MakeTestVChunkConfig();
        TBlocksDirtyMap dirtyMap(
            vchunkConfig,
            DefaultBlockSize,
            DefaultVChunkSize / DefaultBlockSize);

        const THostMask requested = MakePrimaryHosts();
        const THostMask confirmed = MakePrimaryHosts();

        // Complete a full write -> flush -> erase lifecycle so the inflight
        // item for lsn 123 is removed from the map.
        dirtyMap.RegisterInflightWrite(
            MakeKey(123),
            TBlockRange64::WithLength(10, 10));
        dirtyMap.WriteFinished(
            MakeKey(123),
            TBlockRange64::WithLength(10, 10),
            requested,
            confirmed);

        auto flushHint = dirtyMap.MakeFlushHint(1);
        UNIT_ASSERT_EQUAL(false, flushHint.Empty());
        for (const auto& [route, hint]: flushHint.GetAllHints()) {
            dirtyMap.FlushFinished(route, MakePBufferKeys(hint.Segments), {});
        }

        auto eraseHints = dirtyMap.MakeEraseHint(1);
        UNIT_ASSERT_EQUAL(false, eraseHints.Empty());
        for (const auto& [host, hint]: eraseHints.GetAllHints()) {
            dirtyMap.EraseFinished(host, MakePBufferKeys(hint.Segments), {});
        }

        // The inflight item is gone.
        UNIT_ASSERT_VALUES_EQUAL(0, dirtyMap.GetInflightCount());

        // An outdated flush response for the already-removed inflight item must
        // be ignored gracefully. Previously this tripped a Y_ABORT_UNLESS(item)
        // invariant check. Exercise both the flushOk and flushFailed branches
        // on still-enabled destination hosts.
        dirtyMap.FlushFinished(
            THostRoute{.SourceHostIndex = 0, .DestinationHostIndex = 0},
            {MakeKey(123)},
            {});
        dirtyMap.FlushFinished(
            THostRoute{.SourceHostIndex = 1, .DestinationHostIndex = 1},
            {},
            {MakeKey(123)});

        // Nothing should have changed and no new flush hints appear.
        UNIT_ASSERT_VALUES_EQUAL(0, dirtyMap.GetInflightCount());
        UNIT_ASSERT_EQUAL(true, dirtyMap.MakeFlushHint(1).Empty());
    }
}

}   // namespace NYdb::NBS::NBlockStore::NStorage::NPartitionDirect
