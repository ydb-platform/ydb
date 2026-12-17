#include "dirty_map.h"

#include "pbuffer_key_test_helpers.h"
#include "write_hosts_test_helpers.h"

#include <ydb/core/nbs/cloud/blockstore/libs/common/constants.h>
#include <ydb/core/nbs/cloud/blockstore/libs/storage/partition_direct/model/host_roles.h>
#include <ydb/core/nbs/cloud/blockstore/libs/storage/partition_direct/model/region_geometry.h>
#include <ydb/core/nbs/cloud/blockstore/libs/storage/partition_direct/model/vchunk_config.h>
#include <ydb/core/nbs/cloud/blockstore/libs/storage/partition_direct/protos/dirty_map.pb.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NYdb::NBS::NBlockStore::NStorage::NPartitionDirect {

namespace {

////////////////////////////////////////////////////////////////////////////////

constexpr ui64 DefaultVChunkSize = MaxVChunkSize;

TVChunkConfig MakeTestVChunkConfig()
{
    return TVChunkConfig::MakeDefault(
        0,   // VChunkIndex
        DirectBlockGroupHostCount,
        DefaultPrimaryCount);
}

std::shared_ptr<TBlocksDirtyMap> MakeUntouchedDirtyMap(
    const TVChunkConfig& vchunkConfig)
{
    return std::make_shared<TBlocksDirtyMap>(
        CreateArenaAllocatorPool(),
        vchunkConfig,
        false,
        TDirtyMapStateProto{},
        DefaultBlockSize,
        GetVChunkBlockCount(DefaultBlockSize, DefaultVChunkSize));
}

std::shared_ptr<TBlocksDirtyMap> MakeDirtyMap(const TVChunkConfig& vchunkConfig)
{
    return std::make_shared<TBlocksDirtyMap>(
        CreateArenaAllocatorPool(),
        vchunkConfig,
        true,
        TDirtyMapStateProto{},
        DefaultBlockSize,
        GetVChunkBlockCount(DefaultBlockSize, DefaultVChunkSize));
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

void FlushAll(const TFlushHints& flushHint, TBlocksDirtyMap& dirtyMap)
{
    for (const auto& [route, hint]: flushHint.GetAllHints()) {
        dirtyMap.FlushFinished(route, MakePBufferKeys(hint.Segments), {});
    }
}

void EraseAll(const TEraseHints& eraseHints, TBlocksDirtyMap& dirtyMap)
{
    for (const auto& [host, hint]: eraseHints.GetAllHints()) {
        dirtyMap.EraseFinished(host, MakePBufferKeys(hint.Segments), {});
    }
}

void WriteToPrimaryHosts(
    TBlocksDirtyMap& dirtyMap,
    TPBufferKey key,
    TBlockRange16 range)
{
    dirtyMap.RegisterInflightWrite(key, range);
    dirtyMap.WriteFinished(
        key,
        range,
        MakeAnsweredHosts(MakePrimaryHosts(), MakePrimaryHosts()));
}

// A flush Sync that a test left pending: its route and the key of its record.
struct TPendingSync
{
    THostRoute Route;
    TPBufferKey Key;
};

// Leaves an orphaned Sync on each of DDisks 0, 1 and 2, over [10..12],
// [13..15] and [16..18]. Each Sync belongs to a record that is flushed to the
// other three DDisks while the host of the Sync is disabled. The four DDisks
// of vchunkConfig are enabled again on return.
TVector<TPendingSync> LeaveOrphanedSyncs(
    TVChunkConfig& vchunkConfig,
    TBlocksDirtyMap& dirtyMap)
{
    TVector<TPendingSync> orphans;
    for (THostIndex host = 0; host < 3; ++host) {
        const auto key = MakeKey(10 + host);
        WriteToPrimaryHosts(
            dirtyMap,
            key,
            TBlockRange16::WithLength(10 + 3 * host, 3));

        auto hint = dirtyMap.MakeFlushHint(1);
        UNIT_ASSERT_VALUES_EQUAL(4, hint.GetAllHints().size());
        for (const auto& [route, flushHint]: hint.GetAllHints()) {
            if (route.DestinationHostIndex == host) {
                orphans.push_back({.Route = route, .Key = key});
            } else {
                dirtyMap.FlushFinished(route, {key}, {});
            }
        }

        vchunkConfig.DisableHost(host);
        dirtyMap.UpdateConfig(vchunkConfig, true);
        vchunkConfig.EnableHost(host);
        dirtyMap.UpdateConfig(vchunkConfig, true);
    }
    UNIT_ASSERT_VALUES_EQUAL(3, orphans.size());
    UNIT_ASSERT_VALUES_EQUAL(0, dirtyMap.GetFlushPendingCount());
    UNIT_ASSERT_VALUES_EQUAL(3, dirtyMap.GetErasePendingCount());
    return orphans;
}

THostMask GetDestinations(const TFlushHints& flushHints, TPBufferKey key)
{
    THostMask destinations;
    for (const auto& [route, flushHint]: flushHints.GetAllHints()) {
        UNIT_ASSERT_VALUES_EQUAL(1, flushHint.Segments.size());
        UNIT_ASSERT_VALUES_EQUAL(
            key.Print(),
            flushHint.Segments[0].PBufferKey.Print());
        destinations.Set(route.DestinationHostIndex);
    }
    return destinations;
}

}   // namespace

////////////////////////////////////////////////////////////////////////////////

Y_UNIT_TEST_SUITE(TDirtyMapTest)
{
    Y_UNIT_TEST(ShouldEraseOnlyConfirmedBelatedCopy)
    {
        auto dirtyMap = MakeDirtyMap(MakeTestVChunkConfig());

        // The record is not tracked. Every write to H0 succeeded, a write to
        // H1 failed.
        dirtyMap->OnBelatedWrite(
            MakeKey(5),
            MakeAnsweredHosts(
                THostMask::MakeMask({THostIndex{0}, THostIndex{1}}),
                THostMask::MakeOne(THostIndex{0})));

        UNIT_ASSERT_VALUES_EQUAL(
            "H0:1:5;",
            dirtyMap->MakeEraseBelatedHint().DebugPrint());
    }

    Y_UNIT_TEST(ShouldWaitForHedgedWriteBeforeErasingConfirmedCopy)
    {
        auto dirtyMap = MakeDirtyMap(MakeTestVChunkConfig());
        const auto key = MakeKey(5);
        const auto newerKey = MakeKey(6);
        const auto range = TBlockRange16::WithLength(10, 10);
        const auto pending = THostMask::MakeOne(THostIndex{0});

        dirtyMap->RegisterInflightWrite(key, range);
        dirtyMap->WriteFinished(
            key,
            range,
            {.Requested = MakePrimaryHosts(),
             .WithCopy = MakePrimaryHosts(),
             .Confirmed = MakePrimaryHosts().Exclude(pending)});
        FlushAll(dirtyMap->MakeFlushHint(1), *dirtyMap);

        auto eraseHints = dirtyMap->MakeEraseHint(1);
        UNIT_ASSERT_VALUES_EQUAL("H1:1:5;H2:1:5;", eraseHints.DebugPrint());
        EraseAll(eraseHints, *dirtyMap);
        UNIT_ASSERT_VALUES_EQUAL(1, dirtyMap->GetInflightCount());
        UNIT_ASSERT(dirtyMap->GetTargetRestoreBarrier() < key);
        UNIT_ASSERT_VALUES_EQUAL(false, dirtyMap->NeedErase());

        dirtyMap->RegisterInflightWrite(newerKey, range);
        dirtyMap->WriteFinished(
            newerKey,
            range,
            MakeAnsweredHosts(MakePrimaryHosts(), MakePrimaryHosts()));
        FlushAll(dirtyMap->MakeFlushHint(1), *dirtyMap);
        UNIT_ASSERT(dirtyMap->MakeEraseHint(1).GetAllHints().empty());

        dirtyMap->OnBelatedWrite(key, MakeAnsweredHosts(pending, pending));
        UNIT_ASSERT(dirtyMap->MakeEraseBelatedHint().GetAllHints().empty());
        eraseHints = dirtyMap->MakeEraseHint(1);
        UNIT_ASSERT_VALUES_EQUAL("H0:1:5;", eraseHints.DebugPrint());
        EraseAll(eraseHints, *dirtyMap);
        UNIT_ASSERT_VALUES_EQUAL(1, dirtyMap->GetInflightCount());

        eraseHints = dirtyMap->MakeEraseHint(1);
        UNIT_ASSERT_VALUES_EQUAL(
            "H0:1:6;H1:1:6;H2:1:6;",
            eraseHints.DebugPrint());
        EraseAll(eraseHints, *dirtyMap);
        UNIT_ASSERT_VALUES_EQUAL(0, dirtyMap->GetInflightCount());
    }

    // A late error does not prove that the copy is absent, so that host is
    // left to the restore barrier instead of an erase by lsn.
    Y_UNIT_TEST(ShouldCoverHostWithLateWriteErrorByRestoreBarrier)
    {
        auto dirtyMap = MakeDirtyMap(MakeTestVChunkConfig());
        const auto key = MakeKey(5);
        const auto range = TBlockRange16::WithLength(10, 10);
        const auto pending = THostMask::MakeOne(THostIndex{3});
        const auto requested = MakePrimaryHosts().Union(pending);

        dirtyMap->RegisterInflightWrite(key, range);
        dirtyMap->WriteFinished(
            key,
            range,
            {.Requested = requested,
             .WithCopy = MakePrimaryHosts(),
             .Confirmed = MakePrimaryHosts()});
        FlushAll(dirtyMap->MakeFlushHint(1), *dirtyMap);
        EraseAll(dirtyMap->MakeEraseHint(1), *dirtyMap);
        UNIT_ASSERT_VALUES_EQUAL(1, dirtyMap->GetInflightCount());

        dirtyMap->OnBelatedWrite(key, MakeAnsweredHosts(pending, THostMask{}));
        UNIT_ASSERT(dirtyMap->MakeEraseHint(1).GetAllHints().empty());
        UNIT_ASSERT_VALUES_EQUAL(1, dirtyMap->GetInflightCount());
        UNIT_ASSERT(key <= dirtyMap->GetTargetRestoreBarrier());
        dirtyMap->StatePersisted(
            dirtyMap->GetCurrentGeneration(),
            dirtyMap->GetTargetRestoreBarrier());
        UNIT_ASSERT_VALUES_EQUAL(0, dirtyMap->GetInflightCount());
    }

    // One write to H0 succeeded and another failed before the reply. The
    // failed one may still land, so H0 is left to the restore barrier.
    Y_UNIT_TEST(ShouldCoverHostWithEarlyWriteErrorByRestoreBarrier)
    {
        auto dirtyMap = MakeDirtyMap(MakeTestVChunkConfig());
        const auto key = MakeKey(5);
        const auto range = TBlockRange16::WithLength(10, 10);
        const auto uncertain = THostMask::MakeOne(THostIndex{0});

        dirtyMap->RegisterInflightWrite(key, range);
        dirtyMap->WriteFinished(
            key,
            range,
            {.Requested = MakePrimaryHosts(),
             .WithCopy = MakePrimaryHosts(),
             .Confirmed = MakePrimaryHosts().Exclude(uncertain),
             .Uncertain = uncertain});
        FlushAll(dirtyMap->MakeFlushHint(1), *dirtyMap);

        auto eraseHints = dirtyMap->MakeEraseHint(1);
        UNIT_ASSERT_VALUES_EQUAL("H1:1:5;H2:1:5;", eraseHints.DebugPrint());
        EraseAll(eraseHints, *dirtyMap);

        UNIT_ASSERT(dirtyMap->MakeEraseHint(1).GetAllHints().empty());
        UNIT_ASSERT_VALUES_EQUAL(1, dirtyMap->GetInflightCount());
        UNIT_ASSERT(key <= dirtyMap->GetTargetRestoreBarrier());
        dirtyMap->StatePersisted(
            dirtyMap->GetCurrentGeneration(),
            dirtyMap->GetTargetRestoreBarrier());
        UNIT_ASSERT_VALUES_EQUAL(0, dirtyMap->GetInflightCount());
    }

    // H0 has a copy, and its other write fails after the reply. No erase
    // follows, so the belated response itself has to move the restore
    // barrier.
    Y_UNIT_TEST(ShouldAdvanceRestoreBarrierOnBelatedWriteError)
    {
        auto dirtyMap = MakeDirtyMap(MakeTestVChunkConfig());
        const auto key = MakeKey(5);
        const auto range = TBlockRange16::WithLength(10, 10);
        const auto pending = THostMask::MakeOne(THostIndex{0});

        dirtyMap->RegisterInflightWrite(key, range);
        dirtyMap->WriteFinished(
            key,
            range,
            {.Requested = MakePrimaryHosts(),
             .WithCopy = MakePrimaryHosts(),
             .Confirmed = MakePrimaryHosts().Exclude(pending)});
        FlushAll(dirtyMap->MakeFlushHint(1), *dirtyMap);
        EraseAll(dirtyMap->MakeEraseHint(1), *dirtyMap);
        UNIT_ASSERT(dirtyMap->GetTargetRestoreBarrier() < key);

        dirtyMap->OnBelatedWrite(
            key,
            {.Requested = pending, .WithCopy = pending, .Uncertain = pending});
        UNIT_ASSERT_VALUES_EQUAL(false, dirtyMap->NeedErase());
        UNIT_ASSERT(key <= dirtyMap->GetTargetRestoreBarrier());

        dirtyMap->StatePersisted(
            dirtyMap->GetCurrentGeneration(),
            dirtyMap->GetTargetRestoreBarrier());
        UNIT_ASSERT_VALUES_EQUAL(0, dirtyMap->GetInflightCount());
    }

    // The same, but the persisted restore barrier is already above the
    // record: the belated error forgets it at once.
    Y_UNIT_TEST(ShouldForgetRecordUnderRestoreBarrierOnBelatedWriteError)
    {
        auto dirtyMap = MakeDirtyMap(MakeTestVChunkConfig());
        const auto key = MakeKey(5);
        const auto newerKey = MakeKey(6);
        const auto range = TBlockRange16::WithLength(10, 10);
        const auto newerRange = TBlockRange16::WithLength(30, 10);
        const auto pending = THostMask::MakeOne(THostIndex{0});
        const auto silent = THostMask::MakeOne(THostIndex{3});

        dirtyMap->RegisterInflightWrite(key, range);
        dirtyMap->WriteFinished(
            key,
            range,
            {.Requested = MakePrimaryHosts(),
             .WithCopy = MakePrimaryHosts(),
             .Confirmed = MakePrimaryHosts().Exclude(pending)});

        // The newer record leaves H3 to the restore barrier.
        dirtyMap->RegisterInflightWrite(newerKey, newerRange);
        dirtyMap->WriteFinished(
            newerKey,
            newerRange,
            {.Requested = MakePrimaryHosts().Union(silent),
             .WithCopy = MakePrimaryHosts(),
             .Confirmed = MakePrimaryHosts()});
        FlushAll(dirtyMap->MakeFlushHint(1), *dirtyMap);
        EraseAll(dirtyMap->MakeEraseHint(1), *dirtyMap);

        UNIT_ASSERT(newerKey <= dirtyMap->GetTargetRestoreBarrier());
        dirtyMap->StatePersisted(
            dirtyMap->GetCurrentGeneration(),
            dirtyMap->GetTargetRestoreBarrier());
        UNIT_ASSERT_VALUES_EQUAL(1, dirtyMap->GetInflightCount());

        dirtyMap->OnBelatedWrite(
            key,
            {.Requested = pending, .WithCopy = pending, .Uncertain = pending});
        UNIT_ASSERT_VALUES_EQUAL(0, dirtyMap->GetInflightCount());
    }

    Y_UNIT_TEST(ShouldEraseBelatedCopyBeforeForgettingRecord)
    {
        const auto vchunkConfig = MakeTestVChunkConfig();
        auto dirtyMap = MakeDirtyMap(vchunkConfig);

        const auto range = TBlockRange16::WithLength(10, 10);

        // The quorum is reached without H3, which has not responded yet.
        dirtyMap->RegisterInflightWrite(MakeKey(5), range);
        dirtyMap->WriteFinished(
            MakeKey(5),
            range,
            {.Requested = MakeHostMask(true, true, true, true, false),
             .WithCopy = MakePrimaryHosts(),
             .Confirmed = MakePrimaryHosts()});
        FlushAll(dirtyMap->MakeFlushHint(1), *dirtyMap);

        auto eraseHints = dirtyMap->MakeEraseHint(1);
        UNIT_ASSERT_VALUES_EQUAL(
            "H0:1:5;"
            "H1:1:5;"
            "H2:1:5;",
            eraseHints.DebugPrint());

        EraseAll(eraseHints, *dirtyMap);

        // H3 has not responded to the write, so it is not erased. The record
        // stays until the restore barrier is persisted.
        UNIT_ASSERT_VALUES_EQUAL(1, dirtyMap->GetInflightCount());

        dirtyMap->OnBelatedWrite(
            MakeKey(5),
            MakeAnsweredHosts(
                THostMask::MakeMask({THostIndex{3}}),
                THostMask::MakeMask({THostIndex{3}})));

        // H3 confirmed after the others were erased. This is its first erase.
        eraseHints = dirtyMap->MakeEraseHint(1);
        UNIT_ASSERT_VALUES_EQUAL("H3:1:5;", eraseHints.DebugPrint());

        dirtyMap->EraseFinished(THostIndex{3}, {MakeKey(5)}, {});
        UNIT_ASSERT_VALUES_EQUAL(0, dirtyMap->GetInflightCount());
    }

    Y_UNIT_TEST(ShouldEraseBelatedCopyOfForgottenRecord)
    {
        auto dirtyMap = MakeDirtyMap(MakeTestVChunkConfig());
        const auto key = MakeKey(5);
        const auto range = TBlockRange16::WithLength(10, 10);
        const auto pending = THostMask::MakeOne(THostIndex{3});

        // The quorum is reached without H3, which has not responded yet.
        dirtyMap->RegisterInflightWrite(key, range);
        dirtyMap->WriteFinished(
            key,
            range,
            {.Requested = MakePrimaryHosts().Union(pending),
             .WithCopy = MakePrimaryHosts(),
             .Confirmed = MakePrimaryHosts()});
        FlushAll(dirtyMap->MakeFlushHint(1), *dirtyMap);
        EraseAll(dirtyMap->MakeEraseHint(1), *dirtyMap);

        // H3 is left to the restore barrier, so the record is forgotten.
        UNIT_ASSERT(key <= dirtyMap->GetTargetRestoreBarrier());
        dirtyMap->StatePersisted(
            dirtyMap->GetCurrentGeneration(),
            dirtyMap->GetTargetRestoreBarrier());
        UNIT_ASSERT_VALUES_EQUAL(0, dirtyMap->GetInflightCount());

        // The write to H3 succeeds after that: its copy is erased by lsn.
        dirtyMap->OnBelatedWrite(key, MakeAnsweredHosts(pending, pending));
        UNIT_ASSERT_VALUES_EQUAL(
            "H3:1:5;",
            dirtyMap->MakeEraseBelatedHint().DebugPrint());
    }

    Y_UNIT_TEST(ShouldCoverDisabledHostWithHedgedWriteByRestoreBarrier)
    {
        auto config = MakeTestVChunkConfig();
        auto dirtyMap = MakeDirtyMap(config);
        const auto key = MakeKey(5);
        const auto range = TBlockRange16::WithLength(10, 10);
        const auto pending = THostMask::MakeOne(THostIndex{0});

        dirtyMap->RegisterInflightWrite(key, range);
        dirtyMap->WriteFinished(
            key,
            range,
            {.Requested = MakePrimaryHosts(),
             .WithCopy = MakePrimaryHosts(),
             .Confirmed = MakePrimaryHosts().Exclude(pending)});
        FlushAll(dirtyMap->MakeFlushHint(1), *dirtyMap);
        EraseAll(dirtyMap->MakeEraseHint(1), *dirtyMap);
        UNIT_ASSERT(dirtyMap->GetTargetRestoreBarrier() < key);

        config.DisableHost(THostIndex{0});
        dirtyMap->UpdateConfig(config, true);
        UNIT_ASSERT(dirtyMap->MakeEraseHint(1).GetAllHints().empty());
        UNIT_ASSERT_VALUES_EQUAL(1, dirtyMap->GetInflightCount());
        UNIT_ASSERT(key <= dirtyMap->GetTargetRestoreBarrier());
        dirtyMap->StatePersisted(
            dirtyMap->GetCurrentGeneration(),
            dirtyMap->GetTargetRestoreBarrier());
        UNIT_ASSERT_VALUES_EQUAL(0, dirtyMap->GetInflightCount());
    }

    Y_UNIT_TEST(ShouldKeepTotalPBufferCountersAfterRelease)
    {
        const auto vchunkConfig = MakeTestVChunkConfig();
        auto dirtyMap = MakeDirtyMap(vchunkConfig);

        constexpr THostIndex Host = 0;
        constexpr size_t ByteCount = 4096;
        const auto pBufferKey = MakeKey(123);
        const auto range = TBlockRange16::MakeClosedInterval(0, 0);

        for (const auto host: MakePrimaryHosts()) {
            dirtyMap->RestorePBuffer(pBufferKey, range, host);
        }
        dirtyMap->LockPBuffer(pBufferKey);
        dirtyMap->UnlockPBuffer(pBufferKey);
        FlushAll(dirtyMap->MakeFlushHint(1), *dirtyMap);
        EraseAll(dirtyMap->MakeEraseHint(1), *dirtyMap);

        const auto& counters = dirtyMap->GetPBufferCounters(Host);
        UNIT_ASSERT_VALUES_EQUAL(0, counters.Current.Count);
        UNIT_ASSERT_VALUES_EQUAL(0, counters.Current.Size);
        UNIT_ASSERT_VALUES_EQUAL(1, counters.Total.Count);
        UNIT_ASSERT_VALUES_EQUAL(ByteCount, counters.Total.Size);
        UNIT_ASSERT_VALUES_EQUAL(0, counters.CurrentLocked.Count);
        UNIT_ASSERT_VALUES_EQUAL(0, counters.CurrentLocked.Size);
        UNIT_ASSERT_VALUES_EQUAL(1, counters.TotalLocked.Count);
        UNIT_ASSERT_VALUES_EQUAL(ByteCount, counters.TotalLocked.Size);
    }

    Y_UNIT_TEST(ShouldReadWithoutWrites)
    {
        auto vchunkConfig = MakeTestVChunkConfig();
        auto dirtyMap = MakeDirtyMap(vchunkConfig);

        UNIT_ASSERT_VALUES_EQUAL(
            "H0*{Operational,32768};"
            "H1*{Operational,32768};"
            "H2*{Operational,32768};"
            "H3+{Disabled,0};"
            "H4+{Disabled,0};",
            dirtyMap->DebugPrintDDiskState());

        // We should be able to get read hints (default DesiredDDisks =
        // primary).
        auto readHint =
            dirtyMap->MakeReadHint(TBlockRange16::WithLength(10, 10));
        UNIT_ASSERT_VALUES_EQUAL(
            "0{[H0,H1,H2][10..19][0..9]};",
            readHint.DebugPrint());

        // Disable host 0
        vchunkConfig.DisableHost(0);
        dirtyMap->UpdateConfig(vchunkConfig, true);

        readHint = dirtyMap->MakeReadHint(TBlockRange16::WithLength(10, 10));
        UNIT_ASSERT_VALUES_EQUAL(
            "0{[H1,H2][10..19][0..9]};",
            readHint.DebugPrint());
    }

    Y_UNIT_TEST(ShouldResizeHosts)
    {
        auto vchunkConfig = MakeTestVChunkConfig();
        auto dirtyMap = MakeDirtyMap(vchunkConfig);

        vchunkConfig.AppendHost();
        const auto newIdx = static_cast<THostIndex>(5);
        dirtyMap->UpdateConfig(vchunkConfig, true);

        UNIT_ASSERT_VALUES_EQUAL(
            0u,
            dirtyMap->GetPBufferCounters(newIdx).Current.Size);
        UNIT_ASSERT_VALUES_EQUAL(
            "H0*{Operational,32768};"
            "H1*{Operational,32768};"
            "H2*{Operational,32768};"
            "H3+{Disabled,0};"
            "H4+{Disabled,0};"
            "H5+{Disabled,0};",
            dirtyMap->DebugPrintDDiskState());
    }

    Y_UNIT_TEST(ShouldStartExistingDDisksFull)
    {
        auto vchunkConfig = MakeTestVChunkConfig();
        auto dirtyMap = MakeDirtyMap(vchunkConfig);

        UNIT_ASSERT_VALUES_EQUAL(
            "H0*{Operational,32768};"
            "H1*{Operational,32768};"
            "H2*{Operational,32768};"
            "H3+{Disabled,0};"
            "H4+{Disabled,0};",
            dirtyMap->DebugPrintDDiskState());
    }

    Y_UNIT_TEST(ShouldOmitPersistedStateWithoutFreshDDisks)
    {
        auto vchunkConfig = MakeTestVChunkConfig();
        auto dirtyMap = MakeDirtyMap(vchunkConfig);

        UNIT_ASSERT_VALUES_EQUAL(
            0,
            dirtyMap->GetStateForPersist().DDiskStatesSize());

        vchunkConfig.PromoteHost(3);
        dirtyMap->UpdateConfig(vchunkConfig, true);
        UNIT_ASSERT_VALUES_EQUAL(
            vchunkConfig.GetHostCount(),
            dirtyMap->GetStateForPersist().DDiskStatesSize());
    }

    Y_UNIT_TEST(ShouldStartAddedDDiskFullWhenUntouched)
    {
        auto vchunkConfig = MakeTestVChunkConfig();
        auto dirtyMap = MakeUntouchedDirtyMap(vchunkConfig);

        vchunkConfig.PromoteHost(3);
        dirtyMap->UpdateConfig(vchunkConfig, false);
        UNIT_ASSERT_VALUES_EQUAL(
            "H0*{Operational,32768};"
            "H1*{Operational,32768};"
            "H2*{Operational,32768};"
            "H3*{Operational,32768};"
            "H4+{Disabled,0};",
            dirtyMap->DebugPrintDDiskState());
    }

    Y_UNIT_TEST(ShouldStartAddedDDiskBehindWhenTouched)
    {
        auto vchunkConfig = MakeTestVChunkConfig();
        auto dirtyMap = MakeDirtyMap(vchunkConfig);

        vchunkConfig.PromoteHost(3);
        dirtyMap->UpdateConfig(vchunkConfig, true);
        UNIT_ASSERT_VALUES_EQUAL(
            "H0*{Operational,32768};"
            "H1*{Operational,32768};"
            "H2*{Operational,32768};"
            "H3*{Fresh+,0};"
            "H4+{Disabled,0};",
            dirtyMap->DebugPrintDDiskState());
    }

    Y_UNIT_TEST(ShouldSwitchOffline)
    {
        auto vchunkConfig = MakeTestVChunkConfig();
        // Offline H1
        vchunkConfig.EvacuateHost(1);

        auto dirtyMap = MakeDirtyMap(vchunkConfig);

        UNIT_ASSERT_VALUES_EQUAL(
            "H0*{Operational,32768};"
            "H1-{Disabled,0};"
            "H2*{Operational,32768};"
            "H3*{Operational,32768};"
            "H4+{Disabled,0};",
            dirtyMap->DebugPrintDDiskState());

        // Offline H0
        vchunkConfig.EvacuateHost(0);
        dirtyMap->UpdateConfig(vchunkConfig, true);
        UNIT_ASSERT_VALUES_EQUAL(
            "H0-{Disabled,0};"
            "H1-{Disabled,0};"
            "H2*{Operational,32768};"
            "H3*{Operational,32768};"
            "H4*{Fresh+,0};",
            dirtyMap->DebugPrintDDiskState());

        // Offline H3
        vchunkConfig.DisableHost(3);
        vchunkConfig.DemoteHost(3);
        dirtyMap->UpdateConfig(vchunkConfig, true);
        UNIT_ASSERT_VALUES_EQUAL(
            "H0-{Disabled,0};"
            "H1-{Disabled,0};"
            "H2*{Operational,32768};"
            "H3-{Disabled,0};"
            "H4*{Fresh+,0};",
            dirtyMap->DebugPrintDDiskState());

        // Offline H4
        vchunkConfig.DisableHost(4);
        vchunkConfig.DemoteHost(4);
        dirtyMap->UpdateConfig(vchunkConfig, true);
        UNIT_ASSERT_VALUES_EQUAL(
            "H0-{Disabled,0};"
            "H1-{Disabled,0};"
            "H2*{Operational,32768};"
            "H3-{Disabled,0};"
            "H4-{Disabled,0};",
            dirtyMap->DebugPrintDDiskState());

        // Enable H4
        vchunkConfig.EnableHost(4);
        dirtyMap->UpdateConfig(vchunkConfig, true);
        UNIT_ASSERT_VALUES_EQUAL(
            "H0-{Disabled,0};"
            "H1-{Disabled,0};"
            "H2*{Operational,32768};"
            "H3-{Disabled,0};"
            "H4*{Fresh+,0};",
            dirtyMap->DebugPrintDDiskState());

        // Enable H0
        vchunkConfig.EnableHost(0);
        dirtyMap->UpdateConfig(vchunkConfig, true);
        UNIT_ASSERT_VALUES_EQUAL(
            "H0*{Fresh+,0};"
            "H1-{Disabled,0};"
            "H2*{Operational,32768};"
            "H3-{Disabled,0};"
            "H4*{Fresh+,0};",
            dirtyMap->DebugPrintDDiskState());

        // Enable H1
        vchunkConfig.EnableHost(1);
        dirtyMap->UpdateConfig(vchunkConfig, true);
        UNIT_ASSERT_VALUES_EQUAL(
            "H0*{Fresh+,0};"
            "H1+{Disabled,0};"
            "H2*{Operational,32768};"
            "H3-{Disabled,0};"
            "H4*{Fresh+,0};",
            dirtyMap->DebugPrintDDiskState());

        // Enable H3
        vchunkConfig.EnableHost(3);
        dirtyMap->UpdateConfig(vchunkConfig, true);
        UNIT_ASSERT_VALUES_EQUAL(
            "H0*{Fresh+,0};"
            "H1+{Disabled,0};"
            "H2*{Operational,32768};"
            "H3+{Disabled,0};"
            "H4*{Fresh+,0};",
            dirtyMap->DebugPrintDDiskState());
    }

    Y_UNIT_TEST(ShouldNotReadFromFresh)
    {
        auto vchunkConfig = MakeTestVChunkConfig();
        auto dirtyMap = MakeDirtyMap(vchunkConfig);
        dirtyMap->SetReadablePrefixDebugOnly(0, 30 * DefaultBlockSize);
        dirtyMap->SetReadablePrefixDebugOnly(2, 40 * DefaultBlockSize);

        UNIT_ASSERT_VALUES_EQUAL(
            "H0*{Fresh+,30};"
            "H1*{Operational,32768};"
            "H2*{Fresh+,40};"
            "H3+{Disabled,0};"
            "H4+{Disabled,0};",
            dirtyMap->DebugPrintDDiskState());

        // Read below the first Behind range
        auto readHint =
            dirtyMap->MakeReadHint(TBlockRange16::WithLength(10, 10));
        UNIT_ASSERT_VALUES_EQUAL(
            "0{[H0,H1,H2][10..19][0..9]};",
            readHint.DebugPrint());

        // Read crosses the first Behind range
        readHint = dirtyMap->MakeReadHint(TBlockRange16::WithLength(25, 10));
        UNIT_ASSERT_VALUES_EQUAL(
            "0{[H1,H2][25..34][0..9]};",
            readHint.DebugPrint());

        // Read above the readable prefix
        readHint = dirtyMap->MakeReadHint(TBlockRange16::WithLength(30, 10));
        UNIT_ASSERT_VALUES_EQUAL(
            "0{[H1,H2][30..39][0..9]};",
            readHint.DebugPrint());

        // Read above the readable prefix
        readHint = dirtyMap->MakeReadHint(TBlockRange16::WithLength(40, 10));
        UNIT_ASSERT_VALUES_EQUAL(
            "0{[H1][40..49][0..9]};",
            readHint.DebugPrint());
    }

    Y_UNIT_TEST(ShouldReadAfterWriteFinished)
    {
        auto vchunkConfig = MakeTestVChunkConfig();
        auto dirtyMap = MakeDirtyMap(vchunkConfig);

        dirtyMap->RegisterInflightWrite(
            MakeKey(123),
            TBlockRange16::WithLength(10, 10));
        dirtyMap->WriteFinished(
            MakeKey(123),
            TBlockRange16::WithLength(10, 10),
            MakeAnsweredHosts(MakePrimaryHosts(), MakePrimaryHosts()));

        // After write, we should be able to get read hints (read from
        // confirmed PBuffers — hosts {0, 1, 2}).
        auto readHint =
            dirtyMap->MakeReadHint(TBlockRange16::WithLength(10, 10));
        UNIT_ASSERT_VALUES_EQUAL(
            "1:123{[H0,H1,H2][10..19][0..9]};",
            readHint.DebugPrint());

        // Disable host 0.
        vchunkConfig.DisableHost(0);
        dirtyMap->UpdateConfig(vchunkConfig, true);

        readHint = dirtyMap->MakeReadHint(TBlockRange16::WithLength(10, 10));
        // WriteHosts.WithCopy mask is {0, 1, 2}; host 0 is disabled, so it is
        // excluded from the read mask.
        UNIT_ASSERT_VALUES_EQUAL(
            "1:123{[H1,H2][10..19][0..9]};",
            readHint.DebugPrint());

        // Counters on primary PBuffers contain one record with 40960 bytes
        for (THostIndex h: MakePrimaryHosts()) {
            auto counters = dirtyMap->GetPBufferCounters(h);
            UNIT_ASSERT_VALUES_EQUAL(1, counters.Current.Count);
            UNIT_ASSERT_VALUES_EQUAL(40960, counters.Current.Size);
            UNIT_ASSERT_VALUES_EQUAL(1, counters.Total.Count);
            UNIT_ASSERT_VALUES_EQUAL(40960, counters.Total.Size);

            UNIT_ASSERT_VALUES_EQUAL(0, counters.CurrentLocked.Count);
            UNIT_ASSERT_VALUES_EQUAL(0, counters.CurrentLocked.Size);
            UNIT_ASSERT_VALUES_EQUAL(0, counters.TotalLocked.Count);
            UNIT_ASSERT_VALUES_EQUAL(0, counters.TotalLocked.Size);
        }
    }

    Y_UNIT_TEST(ShouldReadAfterWriteFinishedFromLastLsn)
    {
        auto vchunkConfig = MakeTestVChunkConfig();
        auto dirtyMap = MakeDirtyMap(vchunkConfig);

        dirtyMap->RegisterInflightWrite(
            MakeKey(123),
            TBlockRange16::WithLength(10, 10));
        dirtyMap->WriteFinished(
            MakeKey(123),
            TBlockRange16::WithLength(10, 10),
            MakeAnsweredHosts(MakePrimaryHosts(), MakePrimaryHosts()));

        dirtyMap->RegisterInflightWrite(
            MakeKey(124),
            TBlockRange16::WithLength(10, 10));
        dirtyMap->WriteFinished(
            MakeKey(124),
            TBlockRange16::WithLength(10, 10),
            MakeAnsweredHosts(
                MakeHostMask(true, true, false, true, false),
                MakeHostMask(true, true, false, true, false)));

        // After write, we should be able to get read hints
        auto readHint =
            dirtyMap->MakeReadHint(TBlockRange16::WithLength(10, 10));
        UNIT_ASSERT_VALUES_EQUAL(
            "1:124{[H0,H1,H3][10..19][0..9]};",
            readHint.DebugPrint());

        // Disable host 0
        vchunkConfig.DisableHost(0);
        dirtyMap->UpdateConfig(vchunkConfig, true);

        readHint = dirtyMap->MakeReadHint(TBlockRange16::WithLength(10, 10));
        UNIT_ASSERT_VALUES_EQUAL(
            "1:124{[H1,H3][10..19][0..9]};",
            readHint.DebugPrint());

        readHint.RangeHints[0].Lock.Arm();

        {
            // Host 0 contains two records, one locked for read
            auto counters = dirtyMap->GetPBufferCounters(THostIndex{0});
            UNIT_ASSERT_VALUES_EQUAL(2, counters.Current.Count);
            UNIT_ASSERT_VALUES_EQUAL(81920, counters.Current.Size);
            UNIT_ASSERT_VALUES_EQUAL(2, counters.Total.Count);
            UNIT_ASSERT_VALUES_EQUAL(81920, counters.Total.Size);

            UNIT_ASSERT_VALUES_EQUAL(1, counters.CurrentLocked.Count);
            UNIT_ASSERT_VALUES_EQUAL(40960, counters.CurrentLocked.Size);
            UNIT_ASSERT_VALUES_EQUAL(1, counters.TotalLocked.Count);
            UNIT_ASSERT_VALUES_EQUAL(40960, counters.TotalLocked.Size);
        }
        {
            // Host 3 contains one record, one locked for read
            auto counters = dirtyMap->GetPBufferCounters(THostIndex{3});
            UNIT_ASSERT_VALUES_EQUAL(1, counters.Current.Count);
            UNIT_ASSERT_VALUES_EQUAL(40960, counters.Current.Size);
            UNIT_ASSERT_VALUES_EQUAL(1, counters.Total.Count);
            UNIT_ASSERT_VALUES_EQUAL(40960, counters.Total.Size);

            UNIT_ASSERT_VALUES_EQUAL(1, counters.CurrentLocked.Count);
            UNIT_ASSERT_VALUES_EQUAL(40960, counters.CurrentLocked.Size);
            UNIT_ASSERT_VALUES_EQUAL(1, counters.TotalLocked.Count);
            UNIT_ASSERT_VALUES_EQUAL(40960, counters.TotalLocked.Size);
        }
    }

    Y_UNIT_TEST(ShouldWriteAndFlushAndErase)
    {
        const auto vchunkConfig = MakeTestVChunkConfig();
        auto dirtyMap = MakeDirtyMap(vchunkConfig);

        // Without write, we should not get flush hints
        auto flushHint = dirtyMap->MakeFlushHint(1);
        UNIT_ASSERT_EQUAL(true, flushHint.Empty());

        const THostMask requested = MakePrimaryHosts();
        const THostMask confirmed = MakePrimaryHosts();

        // Flush commands should be generated after completing the required
        // number of write operations.
        dirtyMap->RegisterInflightWrite(
            MakeKey(123),
            TBlockRange16::WithLength(10, 10));
        dirtyMap->WriteFinished(
            MakeKey(123),
            TBlockRange16::WithLength(10, 10),
            MakeAnsweredHosts(requested, confirmed));

        // WriteFinished should generate one inflight item
        UNIT_ASSERT_VALUES_EQUAL(1, dirtyMap->GetInflightCount());

        flushHint = dirtyMap->MakeFlushHint(2);
        UNIT_ASSERT_EQUAL(true, flushHint.Empty());

        dirtyMap->RegisterInflightWrite(
            MakeKey(124),
            TBlockRange16::WithLength(20, 10));
        dirtyMap->WriteFinished(
            MakeKey(124),
            TBlockRange16::WithLength(20, 10),
            MakeAnsweredHosts(requested, confirmed));

        // Second writeFinished should generate one more inflight item
        UNIT_ASSERT_VALUES_EQUAL(2, dirtyMap->GetInflightCount());

        flushHint = dirtyMap->MakeFlushHint(2);
        UNIT_ASSERT_VALUES_EQUAL(
            "H0->H0:1:123[10..19],1:124[20..29];"
            "H1->H1:1:123[10..19],1:124[20..29];"
            "H2->H2:1:123[10..19],1:124[20..29];",
            flushHint.DebugPrint());
        // Erase hints should be generated after completing flushing.
        auto eraseHints = dirtyMap->MakeEraseHint(2);
        UNIT_ASSERT_EQUAL(true, eraseHints.Empty());

        // After getting flush hints, we should not get it once again
        {
            auto flushHint = dirtyMap->MakeFlushHint(2);
            UNIT_ASSERT_EQUAL(true, flushHint.Empty());
        }

        // After getting flushing errors, we should get flush hints again
        dirtyMap->FlushFinished(
            THostRoute{.SourceHostIndex = 0, .DestinationHostIndex = 0},
            {MakeKey(123), MakeKey(124)},
            {});
        dirtyMap->FlushFinished(
            THostRoute{.SourceHostIndex = 1, .DestinationHostIndex = 1},
            {MakeKey(123), MakeKey(124)},
            {});
        dirtyMap->FlushFinished(
            THostRoute{.SourceHostIndex = 2, .DestinationHostIndex = 2},
            {},
            {MakeKey(123), MakeKey(124)});

        flushHint = dirtyMap->MakeFlushHint(2);
        UNIT_ASSERT_EQUAL(false, flushHint.Empty());
        UNIT_ASSERT_VALUES_EQUAL(
            "H2->H2:1:123[10..19],1:124[20..29];",
            flushHint.DebugPrint());

        // Complete flushing to third ddisk
        dirtyMap->FlushFinished(
            THostRoute{.SourceHostIndex = 2, .DestinationHostIndex = 2},
            {MakeKey(123), MakeKey(124)},
            {});

        // Erase hints should be generated after completing the required
        // number of write operations.
        eraseHints = dirtyMap->MakeEraseHint(2);
        UNIT_ASSERT_VALUES_EQUAL(
            "H0:1:123,1:124;"
            "H1:1:123,1:124;"
            "H2:1:123,1:124;",
            eraseHints.DebugPrint());

        // After getting erase hints, we should not get it once again
        {
            auto eraseHint = dirtyMap->MakeEraseHint(2);
            UNIT_ASSERT_EQUAL(true, eraseHint.Empty());
        }

        // After getting erasing errors, we should get erase hints again
        dirtyMap->EraseFinished(
            THostIndex{0},
            {MakeKey(123), MakeKey(124)},
            {});
        dirtyMap->EraseFinished(
            THostIndex{1},
            {MakeKey(123), MakeKey(124)},
            {});
        dirtyMap->EraseFinished(
            THostIndex{2},
            {},
            {MakeKey(123), MakeKey(124)});

        eraseHints = dirtyMap->MakeEraseHint(2);
        UNIT_ASSERT_VALUES_EQUAL("H2:1:123,1:124;", eraseHints.DebugPrint());

        // Should still have two inflight items
        UNIT_ASSERT_VALUES_EQUAL(2, dirtyMap->GetInflightCount());

        // Complete erasing from third pbuffer
        dirtyMap->EraseFinished(
            THostIndex{2},
            {MakeKey(123), MakeKey(124)},
            {});
        eraseHints = dirtyMap->MakeEraseHint(2);
        UNIT_ASSERT_EQUAL(true, eraseHints.Empty());

        // Should remove inflight items
        UNIT_ASSERT_VALUES_EQUAL(0, dirtyMap->GetInflightCount());

        // All current counters back to zero.
        for (THostIndex h: MakePrimaryHosts()) {
            auto counters = dirtyMap->GetPBufferCounters(h);
            UNIT_ASSERT_VALUES_EQUAL(0, counters.Current.Count);
            UNIT_ASSERT_VALUES_EQUAL(0, counters.Current.Size);
            UNIT_ASSERT_VALUES_EQUAL(2, counters.Total.Count);
            UNIT_ASSERT_VALUES_EQUAL(81920, counters.Total.Size);
        }
    }

    Y_UNIT_TEST(ShouldReportSafeBarrierForErase)
    {
        const auto vchunkConfig = MakeTestVChunkConfig();
        auto dirtyMap = MakeDirtyMap(vchunkConfig);

        const THostMask requested = MakePrimaryHosts();
        const THostMask confirmed = MakePrimaryHosts();
        const auto range1 = TBlockRange16::WithLength(10, 10);
        const auto range2 = TBlockRange16::WithLength(20, 10);

        // No inflight writes mean no safe barrier.
        UNIT_ASSERT(!dirtyMap->GetSafeBarrierForErase().has_value());

        // A write counts towards the barrier from the moment it is
        // registered (pending), before any PBuffer acknowledges it.
        dirtyMap->RegisterInflightWrite(MakeKey(123), range1);
        UNIT_ASSERT_VALUES_EQUAL(
            MakeKey(123).Print(),
            dirtyMap->GetSafeBarrierForErase()->Print());

        // The barrier tracks the minimum inflight lsn.
        dirtyMap->RegisterInflightWrite(MakeKey(124), range2);
        UNIT_ASSERT_VALUES_EQUAL(
            MakeKey(123).Print(),
            dirtyMap->GetSafeBarrierForErase()->Print());

        // The lsn stays inflight through the written and flushed states, so the
        // barrier does not advance past a not-yet-erased write.
        dirtyMap->WriteFinished(
            MakeKey(123),
            range1,
            MakeAnsweredHosts(requested, confirmed));
        dirtyMap->WriteFinished(
            MakeKey(124),
            range2,
            MakeAnsweredHosts(requested, confirmed));
        UNIT_ASSERT_VALUES_EQUAL(
            MakeKey(123).Print(),
            dirtyMap->GetSafeBarrierForErase()->Print());

        auto flushHint = dirtyMap->MakeFlushHint(2);
        UNIT_ASSERT(!flushHint.Empty());
        UNIT_ASSERT_VALUES_EQUAL(
            MakeKey(123).Print(),
            dirtyMap->GetSafeBarrierForErase()->Print());
        FlushAll(flushHint, *dirtyMap);
        UNIT_ASSERT_VALUES_EQUAL(
            MakeKey(123).Print(),
            dirtyMap->GetSafeBarrierForErase()->Print());

        // Erasing lsn 123 from only a sub-quorum of hosts keeps it inflight, so
        // the barrier is still held at 123.
        auto eraseHint = dirtyMap->MakeEraseHint(2);
        UNIT_ASSERT(!eraseHint.Empty());
        dirtyMap->EraseFinished(THostIndex{0}, {MakeKey(123)}, {});
        dirtyMap->EraseFinished(THostIndex{1}, {MakeKey(123)}, {});
        UNIT_ASSERT_VALUES_EQUAL(
            MakeKey(123).Print(),
            dirtyMap->GetSafeBarrierForErase()->Print());

        // Once 123 is erased everywhere it leaves the inflight map and the
        // barrier advances to 124.
        dirtyMap->EraseFinished(THostIndex{2}, {MakeKey(123)}, {});
        UNIT_ASSERT_VALUES_EQUAL(
            MakeKey(124).Print(),
            dirtyMap->GetSafeBarrierForErase()->Print());

        // Erasing 124 everywhere drains the map -> no barrier.
        dirtyMap->EraseFinished(THostIndex{0}, {MakeKey(124)}, {});
        dirtyMap->EraseFinished(THostIndex{1}, {MakeKey(124)}, {});
        dirtyMap->EraseFinished(THostIndex{2}, {MakeKey(124)}, {});
        UNIT_ASSERT(!dirtyMap->GetSafeBarrierForErase().has_value());
        UNIT_ASSERT_VALUES_EQUAL(0, dirtyMap->GetInflightCount());
    }

    Y_UNIT_TEST(ShouldNotHoldSafeBarrierForSubQuorumWrite)
    {
        const auto vchunkConfig = MakeTestVChunkConfig();
        auto dirtyMap = MakeDirtyMap(vchunkConfig);

        const auto range = TBlockRange16::WithLength(10, 10);

        // A registered (pending) write holds the barrier.
        dirtyMap->RegisterInflightWrite(MakeKey(123), range);
        UNIT_ASSERT_VALUES_EQUAL(
            MakeKey(123).Print(),
            dirtyMap->GetSafeBarrierForErase()->Print());

        // A write that fails to reach a quorum of PBuffers drops its pending
        // entry and stops holding the barrier.
        dirtyMap->WriteFinished(
            MakeKey(123),
            range,
            MakeAnsweredHosts(
                MakePrimaryHosts(),
                // 2 < quorum 3
                MakeHostMask(true, true, false, false, false)));
        UNIT_ASSERT(!dirtyMap->GetSafeBarrierForErase().has_value());
        UNIT_ASSERT_VALUES_EQUAL(0, dirtyMap->GetInflightCount());
    }

    // A late erase response for a record that already left the inflight map
    // must be a no-op, not a crash of the tablet. Covers both a late success
    // and a late failure for a forgotten lsn; the sequence that leads to this
    // state in production is pinned by
    // ShouldIgnoreLateEraseAckAfterHostDisabled below.
    Y_UNIT_TEST(ShouldIgnoreLateEraseAckForForgottenLsn)
    {
        const auto vchunkConfig = MakeTestVChunkConfig();
        auto dirtyMap = MakeDirtyMap(vchunkConfig);

        const auto range = TBlockRange16::WithLength(10, 10);
        dirtyMap->RegisterInflightWrite(MakeKey(100), range);
        dirtyMap->WriteFinished(
            MakeKey(100),
            range,
            MakeAnsweredHosts(MakePrimaryHosts(), MakePrimaryHosts()));

        auto flushHint = dirtyMap->MakeFlushHint(1);
        UNIT_ASSERT(!flushHint.Empty());
        FlushAll(flushHint, *dirtyMap);

        auto eraseHints = dirtyMap->MakeEraseHint(1);
        UNIT_ASSERT(!eraseHints.Empty());
        EraseAll(eraseHints, *dirtyMap);
        UNIT_ASSERT_VALUES_EQUAL(0, dirtyMap->GetInflightCount());

        // A late success and a late failure for the forgotten lsn: the
        // record is long gone, both must be no-ops.
        dirtyMap->EraseFinished(THostIndex{2}, {MakeKey(100)}, {});
        dirtyMap->EraseFinished(THostIndex{2}, {}, {MakeKey(100)});
        UNIT_ASSERT_VALUES_EQUAL(0, dirtyMap->GetInflightCount());
    }

    // The sequence that forgets a record while its host still owes a
    // response: the erase on one host does not complete in time, the host
    // gets disabled and the record is dropped from tracking, and only then
    // the genuine response from that host arrives. It must be a no-op.
    Y_UNIT_TEST(ShouldIgnoreLateEraseAckAfterHostDisabled)
    {
        auto vchunkConfig = MakeTestVChunkConfig();
        auto dirtyMap = MakeDirtyMap(vchunkConfig);

        const auto range = TBlockRange16::WithLength(10, 10);
        dirtyMap->RegisterInflightWrite(MakeKey(100), range);
        dirtyMap->WriteFinished(
            MakeKey(100),
            range,
            MakeAnsweredHosts(MakePrimaryHosts(), MakePrimaryHosts()));

        auto flushHint = dirtyMap->MakeFlushHint(1);
        UNIT_ASSERT(!flushHint.Empty());
        FlushAll(flushHint, *dirtyMap);

        auto eraseHints = dirtyMap->MakeEraseHint(1);
        UNIT_ASSERT(!eraseHints.Empty());
        dirtyMap->EraseFinished(THostIndex{0}, {MakeKey(100)}, {});
        dirtyMap->EraseFinished(THostIndex{1}, {MakeKey(100)}, {});
        // The erase on host 2 does not complete in time: the request is
        // marked failed and re-queued.
        dirtyMap->EraseFinished(THostIndex{2}, {}, {MakeKey(100)});
        UNIT_ASSERT_VALUES_EQUAL(1, dirtyMap->GetInflightCount());

        // The host gets disabled: nothing is sent to it, the record waits
        // for the barrier.
        vchunkConfig.DisableHost(2);
        dirtyMap->UpdateConfig(vchunkConfig, true);
        auto retryHints = dirtyMap->MakeEraseHint(1);
        UNIT_ASSERT(retryHints.Empty());
        UNIT_ASSERT_VALUES_EQUAL(1, dirtyMap->GetInflightCount());
        UNIT_ASSERT_VALUES_EQUAL(
            MakeKey(100).Print(),
            dirtyMap->GetTargetRestoreBarrier().Print());

        dirtyMap->StatePersisted(
            dirtyMap->GetCurrentGeneration(),
            dirtyMap->GetTargetRestoreBarrier());
        UNIT_ASSERT_VALUES_EQUAL(0, dirtyMap->GetInflightCount());

        // The genuine response from the disabled host finally arrives.
        dirtyMap->EraseFinished(THostIndex{2}, {MakeKey(100)}, {});
        UNIT_ASSERT_VALUES_EQUAL(0, dirtyMap->GetInflightCount());
    }

    Y_UNIT_TEST(ShouldWriteAndFlushAndEraseWhenAdditionalHandOffDesired)
    {
        auto vchunkConfig = MakeTestVChunkConfig();
        auto dirtyMap = MakeDirtyMap(vchunkConfig);

        // Promote hand-off H3 to primary.
        vchunkConfig.PromoteHost(3);
        dirtyMap->UpdateConfig(vchunkConfig, true);
        dirtyMap->SetReadablePrefixDebugOnly(3, DefaultBlockSize * 1024);
        UNIT_ASSERT_VALUES_EQUAL(
            "H0*{Operational,32768};"
            "H1*{Operational,32768};"
            "H2*{Operational,32768};"
            "H3*{Fresh+,1024};"
            "H4+{Disabled,0};",
            dirtyMap->DebugPrintDDiskState());

        // Written to 2 primary and 1 hand-off
        const THostMask requested =
            MakeHostMask(false, true, true, true, false);
        const THostMask confirmed = requested;

        dirtyMap->RegisterInflightWrite(
            MakeKey(123),
            TBlockRange16::WithLength(10, 10));
        dirtyMap->WriteFinished(
            MakeKey(123),
            TBlockRange16::WithLength(10, 10),
            MakeAnsweredHosts(requested, confirmed));

        auto flushHint = dirtyMap->MakeFlushHint(1);
        UNIT_ASSERT_VALUES_EQUAL(
            "H1->H0:1:123[10..19];"   // Cross-node
            "H1->H1:1:123[10..19];"
            "H2->H2:1:123[10..19];"
            "H3->H3:1:123[10..19];",
            flushHint.DebugPrint());
        FlushAll(flushHint, *dirtyMap);

        // Erase hints
        auto eraseHints = dirtyMap->MakeEraseHint(1);
        UNIT_ASSERT_VALUES_EQUAL(
            "H1:1:123;"
            "H2:1:123;"
            "H3:1:123;",
            eraseHints.DebugPrint());
        EraseAll(eraseHints, *dirtyMap);
    }

    // A Fresh DDisk has range tracking enabled. When a write is flushed to it,
    // FlushCompleted must remove the up-to-date range from Behind.
    // Operational DDisks have tracking disabled, so they record nothing.
    Y_UNIT_TEST(ShouldRemoveFlushedRangeFromBehindOnFreshDDisk)
    {
        auto vchunkConfig = MakeTestVChunkConfig();
        auto dirtyMap = MakeDirtyMap(vchunkConfig);

        // Promote hand-off H3 to primary and leave only a short readable
        // prefix.
        vchunkConfig.PromoteHost(3);
        dirtyMap->UpdateConfig(vchunkConfig, true);
        dirtyMap->SetReadablePrefixDebugOnly(3, DefaultBlockSize * 5);
        UNIT_ASSERT_VALUES_EQUAL(
            "H0*{Operational,32768};"
            "H1*{Operational,32768};"
            "H2*{Operational,32768};"
            "H3*{Fresh+,5};"
            "H4+{Disabled,0};",
            dirtyMap->DebugPrintDDiskState());

        // The unsynced tail is tracked as Behind before the flush.
        UNIT_ASSERT_VALUES_EQUAL(
            "  H3: [5..32767]\n",
            dirtyMap->DebugPrintBehind());

        // Write above the readable prefix to all four DDisks.
        const THostMask requested = MakeHostMask(true, true, true, true, false);
        dirtyMap->RegisterInflightWrite(
            MakeKey(123),
            TBlockRange16::WithLength(10, 10));
        dirtyMap->WriteFinished(
            MakeKey(123),
            TBlockRange16::WithLength(10, 10),
            MakeAnsweredHosts(requested, requested));

        // Finish flushes to every DDisk.
        auto flushHint = dirtyMap->MakeFlushHint(1);
        UNIT_ASSERT_EQUAL(false, flushHint.Empty());
        FlushAll(flushHint, *dirtyMap);

        // Only the Fresh host H3 updates its Behind map; the Operational hosts
        // do not track completed flushes.
        UNIT_ASSERT_VALUES_EQUAL(
            "  H3: [5..9][20..32767]\n",
            dirtyMap->DebugPrintBehind());

        // Drain erases so the inflight map ends clean.
        auto eraseHints = dirtyMap->MakeEraseHint(1);
        EraseAll(eraseHints, *dirtyMap);
        UNIT_ASSERT_VALUES_EQUAL(0, dirtyMap->GetInflightCount());
    }

    Y_UNIT_TEST(ShouldWriteAndFlushAndEraseWithOneDisabled)
    {
        auto vchunkConfig = MakeTestVChunkConfig();

        // Host 0 disabled, hosts 1,2,3 primary, host 4 hand-off.
        vchunkConfig.PromoteHost(3);
        TString error;
        vchunkConfig.EvacuateHost(0);
        UNIT_ASSERT_VALUES_EQUAL("", error);
        auto dirtyMap = MakeDirtyMap(vchunkConfig);
        dirtyMap->SetReadablePrefixDebugOnly(3, DefaultBlockSize * 1024);

        // Written to two primary and one hand-off
        const THostMask requested =
            MakeHostMask(false, true, true, true, false);
        const THostMask confirmed = requested;

        dirtyMap->RegisterInflightWrite(
            MakeKey(123),
            TBlockRange16::WithLength(10, 10));
        dirtyMap->WriteFinished(
            MakeKey(123),
            TBlockRange16::WithLength(10, 10),
            MakeAnsweredHosts(requested, confirmed));

        auto flushHint = dirtyMap->MakeFlushHint(1);
        UNIT_ASSERT_VALUES_EQUAL(
            "H1->H1:1:123[10..19];"
            "H1->H4:1:123[10..19];"   // ???
            "H2->H2:1:123[10..19];"
            "H3->H3:1:123[10..19];",
            flushHint.DebugPrint());
        FlushAll(flushHint, *dirtyMap);

        // Erase hints
        auto eraseHints = dirtyMap->MakeEraseHint(1);
        UNIT_ASSERT_VALUES_EQUAL(
            "H1:1:123;"
            "H2:1:123;"
            "H3:1:123;",
            eraseHints.DebugPrint());
        EraseAll(eraseHints, *dirtyMap);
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
        auto dirtyMap = MakeDirtyMap(vchunkConfig);
        dirtyMap->SetReadablePrefixDebugOnly(3, DefaultBlockSize * 1024);
        dirtyMap->SetReadablePrefixDebugOnly(4, DefaultBlockSize * 1024);
        UNIT_ASSERT_VALUES_EQUAL(
            "H0-{Disabled,0};"
            "H1-{Disabled,0};"
            "H2*{Operational,32768};"
            "H3*{Fresh+,1024};"
            "H4*{Fresh+,1024};",
            dirtyMap->DebugPrintDDiskState());

        // Written to one primary and two hand-off
        const THostMask requested =
            MakeHostMask(false, false, true, true, true);
        const THostMask confirmed = requested;

        dirtyMap->RegisterInflightWrite(
            MakeKey(123),
            TBlockRange16::WithLength(10, 10));
        dirtyMap->WriteFinished(
            MakeKey(123),
            TBlockRange16::WithLength(10, 10),
            MakeAnsweredHosts(requested, confirmed));

        auto flushHint = dirtyMap->MakeFlushHint(1);
        UNIT_ASSERT_VALUES_EQUAL(
            "H2->H2:1:123[10..19];"
            "H3->H3:1:123[10..19];"
            "H4->H4:1:123[10..19];",
            flushHint.DebugPrint());
        FlushAll(flushHint, *dirtyMap);

        // Erase hints
        auto eraseHints = dirtyMap->MakeEraseHint(1);
        UNIT_ASSERT_VALUES_EQUAL(
            "H2:1:123;"
            "H3:1:123;"
            "H4:1:123;",
            eraseHints.DebugPrint());
        EraseAll(eraseHints, *dirtyMap);
    }

    Y_UNIT_TEST(ShouldNotFlushAndEraseFromDisabled)
    {
        auto vchunkConfig = MakeTestVChunkConfig();
        // Host 0 disabled; hosts 1,2,3 primary; host 4 hand-off.
        vchunkConfig.EvacuateHost(0);

        auto dirtyMap = MakeDirtyMap(vchunkConfig);
        dirtyMap->SetReadablePrefixDebugOnly(3, DefaultBlockSize * 1024);
        UNIT_ASSERT_VALUES_EQUAL(
            "H0-{Disabled,0};"
            "H1*{Operational,32768};"
            "H2*{Operational,32768};"
            "H3*{Fresh+,1024};"
            "H4+{Disabled,0};",
            dirtyMap->DebugPrintDDiskState());

        // Written to all 3 primary PBuffers (hosts 0,1,2). Host 0 is disabled,
        // but the data is still on its PBuffer.
        const THostMask requested =
            MakeHostMask(true, true, true, false, false);
        const THostMask confirmed = requested;

        dirtyMap->RegisterInflightWrite(
            MakeKey(123),
            TBlockRange16::WithLength(10, 10));
        dirtyMap->WriteFinished(
            MakeKey(123),
            TBlockRange16::WithLength(10, 10),
            MakeAnsweredHosts(requested, confirmed));

        auto flushHint = dirtyMap->MakeFlushHint(1);
        UNIT_ASSERT_VALUES_EQUAL(
            "H1->H1:1:123[10..19];"
            "H1->H3:1:123[10..19];"
            "H2->H2:1:123[10..19];",
            flushHint.DebugPrint());
        FlushAll(flushHint, *dirtyMap);

        // Erase hints
        auto eraseHints = dirtyMap->MakeEraseHint(1);
        UNIT_ASSERT_VALUES_EQUAL(
            "H1:1:123;"
            "H2:1:123;",
            eraseHints.DebugPrint());
        EraseAll(eraseHints, *dirtyMap);
        // The copy on the disabled host 0 is left to the restore barrier.
        UNIT_ASSERT_VALUES_EQUAL(1, dirtyMap->GetInflightCount());
        UNIT_ASSERT_VALUES_EQUAL(
            MakeKey(123).Print(),
            dirtyMap->GetTargetRestoreBarrier().Print());
        dirtyMap->StatePersisted(
            dirtyMap->GetCurrentGeneration(),
            dirtyMap->GetTargetRestoreBarrier());
        UNIT_ASSERT_VALUES_EQUAL(0, dirtyMap->GetInflightCount());
    }

    Y_UNIT_TEST(ShouldFlushAcrossReadablePrefix)
    {
        auto vchunkConfig = MakeTestVChunkConfig();
        // Disable DDisks H2
        // Promote DDisks H3 (hosts 0,1,2,3 primary)
        // Available DDisks is enough for a quorum.
        vchunkConfig.DisableHost(2);
        vchunkConfig.PromoteHost(3);
        auto dirtyMap = MakeDirtyMap(vchunkConfig);
        dirtyMap->SetReadablePrefixDebugOnly(3, 100);

        const THostMask requested =
            MakeHostMask(true, true, false, true, false);
        const THostMask confirmed = requested;

        // Range below readable prefix. Should be flushed to 3 enabled ddisks.
        dirtyMap->RegisterInflightWrite(
            MakeKey(123),
            TBlockRange16::WithLength(10, 10));
        dirtyMap->WriteFinished(
            MakeKey(123),
            TBlockRange16::WithLength(10, 10),
            MakeAnsweredHosts(requested, confirmed));
        // Range crosses readable prefix. Should be flushed to 3 enabled ddisks.
        dirtyMap->RegisterInflightWrite(
            MakeKey(124),
            TBlockRange16::WithLength(95, 10));
        dirtyMap->WriteFinished(
            MakeKey(124),
            TBlockRange16::WithLength(95, 10),
            MakeAnsweredHosts(requested, confirmed));
        // Range beyond readable prefix. Should be flushed to 3 enabled ddisks.
        // Because it overlaps 124, this record must be flushed after 124.
        dirtyMap->RegisterInflightWrite(
            MakeKey(125),
            TBlockRange16::WithLength(100, 10));
        dirtyMap->WriteFinished(
            MakeKey(125),
            TBlockRange16::WithLength(100, 10),
            MakeAnsweredHosts(requested, confirmed));

        auto flushHint = dirtyMap->MakeFlushHint(3);
        UNIT_ASSERT_VALUES_EQUAL(
            "H0->H0:1:123[10..19],1:124[95..104];"
            "H1->H1:1:123[10..19],1:124[95..104];"
            "H3->H3:1:123[10..19],1:124[95..104];",
            flushHint.DebugPrint());

        FlushAll(flushHint, *dirtyMap);

        auto deferredHint = dirtyMap->MakeFlushHint(1);
        UNIT_ASSERT_VALUES_EQUAL(
            "H0->H0:1:125[100..109];"
            "H1->H1:1:125[100..109];"
            "H3->H3:1:125[100..109];",
            deferredHint.DebugPrint());
    }

    Y_UNIT_TEST(ShouldNotFlushWhileOlderOverlappingWriteIsNotFlushed)
    {
        const auto vchunkConfig = MakeTestVChunkConfig();
        auto dirtyMap = MakeDirtyMap(vchunkConfig);

        const auto range = TBlockRange16::WithLength(10, 10);
        const auto disjointRange = TBlockRange16::WithLength(100, 10);

        dirtyMap->RegisterInflightWrite(MakeKey(10), range);
        dirtyMap->RegisterInflightWrite(MakeKey(20), range);
        dirtyMap->WriteFinished(
            MakeKey(20),
            range,
            MakeAnsweredHosts(MakePrimaryHosts(), MakePrimaryHosts()));

        dirtyMap->RegisterInflightWrite(MakeKey(30), disjointRange);
        dirtyMap->WriteFinished(
            MakeKey(30),
            disjointRange,
            MakeAnsweredHosts(MakePrimaryHosts(), MakePrimaryHosts()));

        auto hint = dirtyMap->MakeFlushHint(1);
        UNIT_ASSERT_C(
            hint.DebugPrint().find(":20[") == TString::npos,
            "newer overlapping write got a flush hint while the older one is "
            "not flushed: "
                << hint.DebugPrint());
        UNIT_ASSERT_C(
            hint.DebugPrint().find(":30[") != TString::npos,
            "disjoint write must not be affected by the ordering gate: "
                << hint.DebugPrint());

        dirtyMap->WriteFinished(
            MakeKey(10),
            range,
            MakeAnsweredHosts(MakePrimaryHosts(), MakePrimaryHosts()));
        auto olderHint = dirtyMap->MakeFlushHint(1);
        UNIT_ASSERT_C(
            olderHint.DebugPrint().find(":10[") != TString::npos,
            "older write must flush once it reaches the quorum: "
                << olderHint.DebugPrint());
        UNIT_ASSERT_C(
            olderHint.DebugPrint().find(":20[") == TString::npos,
            "newer write must wait until the older one is flushed, not just "
            "requested: "
                << olderHint.DebugPrint());

        FlushAll(olderHint, *dirtyMap);
        auto newerHint = dirtyMap->MakeFlushHint(1);
        UNIT_ASSERT_C(
            newerHint.DebugPrint().find(":20[") != TString::npos,
            "newer write must flush after the older one landed: "
                << newerHint.DebugPrint());
    }

    Y_UNIT_TEST(ShouldKeepFlushTransportRegistryOnlyWhileSyncsArePending)
    {
        auto vchunkConfig = MakeTestVChunkConfig();
        auto dirtyMap = MakeDirtyMap(vchunkConfig);

        // An idle vchunk keeps no registry of pending Syncs.
        UNIT_ASSERT_VALUES_EQUAL(
            0,
            dirtyMap->GetFlushTransportRegistryCountDebugOnly());

        const auto range = TBlockRange16::WithLength(10, 10);
        const auto key = MakeKey(10);
        WriteToPrimaryHosts(*dirtyMap, key, range);

        auto hint = dirtyMap->MakeFlushHint(1);
        UNIT_ASSERT_VALUES_EQUAL(3, hint.GetAllHints().size());
        UNIT_ASSERT_VALUES_EQUAL(
            3,
            dirtyMap->GetFlushTransportRegistryCountDebugOnly());

        // The registry of a DDisk is released when its last Sync completes.
        FlushAll(hint, *dirtyMap);
        UNIT_ASSERT_VALUES_EQUAL(
            0,
            dirtyMap->GetFlushTransportRegistryCountDebugOnly());
    }

    Y_UNIT_TEST(ShouldNotFlushToDDiskWithPendingFlushAfterReenable)
    {
        auto vchunkConfig = MakeTestVChunkConfig();
        auto dirtyMap = MakeDirtyMap(vchunkConfig);

        const auto range = TBlockRange16::WithLength(10, 10);
        const auto keyA = MakeKey(10);
        const auto keyB = MakeKey(20);
        for (const auto key: {keyA, keyB}) {
            WriteToPrimaryHosts(*dirtyMap, key, range);
        }

        auto hintA = dirtyMap->MakeFlushHint(1);
        UNIT_ASSERT_VALUES_EQUAL(
            "H0->H0:1:10[10..19];"
            "H1->H1:1:10[10..19];"
            "H2->H2:1:10[10..19];",
            hintA.DebugPrint());

        // The flush of A to DDisk 0 stays pending there, the others confirm.
        const THostRoute route0{
            .SourceHostIndex = 0,
            .DestinationHostIndex = 0};
        for (const auto& [route, hint]: hintA.GetAllHints()) {
            if (route.DestinationHostIndex != 0) {
                dirtyMap->FlushFinished(
                    route,
                    MakePBufferKeys(hint.Segments),
                    {});
            }
        }

        // Host 0 is disabled and enabled again while its Sync is pending.
        vchunkConfig.DisableHost(0);
        dirtyMap->UpdateConfig(vchunkConfig, true);
        UNIT_ASSERT(dirtyMap->MakeFlushHint(1).Empty());
        vchunkConfig.EnableHost(0);
        dirtyMap->UpdateConfig(vchunkConfig, true);

        // No other Sync of the range may be sent to DDisk 0 meanwhile.
        UNIT_ASSERT_VALUES_EQUAL("", dirtyMap->MakeFlushHint(1).DebugPrint());

        // The original Sync completes. Its request was dropped when the host
        // was disabled, so the record flushes to DDisk 0 again.
        dirtyMap->FlushFinished(route0, {keyA}, {});
        auto retryA = dirtyMap->MakeFlushHint(1);
        UNIT_ASSERT_VALUES_EQUAL("H0->H0:1:10[10..19];", retryA.DebugPrint());

        // B waits for the flush of A and is flushed after it.
        UNIT_ASSERT_VALUES_EQUAL("", dirtyMap->MakeFlushHint(1).DebugPrint());
        FlushAll(retryA, *dirtyMap);
        UNIT_ASSERT_VALUES_EQUAL(
            "H0->H0:1:20[10..19];"
            "H1->H1:1:20[10..19];"
            "H2->H2:1:20[10..19];",
            dirtyMap->MakeFlushHint(1).DebugPrint());
    }

    Y_UNIT_TEST(ShouldNotFlushNewerRecordToDDiskWithOrphanedFlush)
    {
        auto vchunkConfig = MakeTestVChunkConfig();
        vchunkConfig.PromoteHost(3);
        auto dirtyMap = MakeDirtyMap(vchunkConfig);
        dirtyMap->SetReadablePrefixDebugOnly(3, DefaultBlockSize * 1024);

        const auto range = TBlockRange16::WithLength(10, 10);
        const auto keyA = MakeKey(10);
        const auto keyB = MakeKey(20);
        WriteToPrimaryHosts(*dirtyMap, keyA, range);

        // The flush of A to DDisk 0 stays pending, the others confirm.
        auto hintA = dirtyMap->MakeFlushHint(1);
        THostRoute route0;
        for (const auto& [route, flushHint]: hintA.GetAllHints()) {
            if (route.DestinationHostIndex == 0) {
                route0 = route;
            } else {
                dirtyMap->FlushFinished(
                    route,
                    MakePBufferKeys(flushHint.Segments),
                    {});
            }
        }
        UNIT_ASSERT_VALUES_EQUAL(0, route0.DestinationHostIndex);

        // Host 0 is disabled, so A is flushed to the remaining quorum and no
        // longer holds back newer overlapping records. Then host 0 is
        // enabled again.
        vchunkConfig.DisableHost(0);
        dirtyMap->UpdateConfig(vchunkConfig, true);
        vchunkConfig.EnableHost(0);
        dirtyMap->UpdateConfig(vchunkConfig, true);
        UNIT_ASSERT_VALUES_EQUAL(1, dirtyMap->GetErasePendingCount());

        // B is flushed to every desired DDisk but DDisk 0, where the Sync of
        // A is still pending.
        WriteToPrimaryHosts(*dirtyMap, keyB, range);
        const auto hintB = dirtyMap->MakeFlushHint(1);
        UNIT_ASSERT_VALUES_EQUAL(
            THostMask::MakeAll(4).Exclude(THostMask::MakeOne(0)).Print(),
            GetDestinations(hintB, keyB).Print());

        // Once the Sync of A completes, B is flushed to DDisk 0 too. The
        // response of the dropped request does not change A.
        dirtyMap->FlushFinished(route0, {keyA}, {});
        UNIT_ASSERT_VALUES_EQUAL(1, dirtyMap->GetErasePendingCount());
        const auto retryB = dirtyMap->MakeFlushHint(1);
        UNIT_ASSERT_VALUES_EQUAL(
            THostMask::MakeOne(0).Print(),
            GetDestinations(retryB, keyB).Print());
    }

    Y_UNIT_TEST(ShouldFlushRecordPostponedByOrphanedSyncsAfterHostsReturn)
    {
        auto vchunkConfig = MakeTestVChunkConfig();
        vchunkConfig.PromoteHost(3);
        auto dirtyMap = MakeDirtyMap(vchunkConfig);
        dirtyMap->SetReadablePrefixDebugOnly(3, DefaultBlockSize * 1024);

        const auto orphans = LeaveOrphanedSyncs(vchunkConfig, *dirtyMap);

        // The newer record overlaps the three orphaned Syncs. With DDisk 3
        // disabled, every enabled destination still has a pending Sync over
        // the range, so nothing is sent.
        vchunkConfig.DisableHost(3);
        dirtyMap->UpdateConfig(vchunkConfig, true);
        const auto key = MakeKey(20);
        WriteToPrimaryHosts(*dirtyMap, key, TBlockRange16::WithLength(10, 9));
        UNIT_ASSERT(dirtyMap->MakeFlushHint(1).GetAllHints().empty());

        // The orphaned Syncs complete while every host is disabled.
        for (THostIndex host = 0; host < 3; ++host) {
            vchunkConfig.DisableHost(host);
        }
        dirtyMap->UpdateConfig(vchunkConfig, true);
        for (const auto& orphan: orphans) {
            dirtyMap->FlushFinished(orphan.Route, {orphan.Key}, {});
        }
        UNIT_ASSERT_VALUES_EQUAL(
            0,
            dirtyMap->GetFlushTransportRegistryCountDebugOnly());
        UNIT_ASSERT(dirtyMap->MakeFlushHint(1).GetAllHints().empty());

        // When the hosts return, the record is flushed to all of them.
        for (THostIndex host = 0; host < 4; ++host) {
            vchunkConfig.EnableHost(host);
        }
        dirtyMap->UpdateConfig(vchunkConfig, true);
        const auto hint = dirtyMap->MakeFlushHint(1);
        UNIT_ASSERT_VALUES_EQUAL(
            THostMask::MakeAll(4).Print(),
            GetDestinations(hint, key).Print());
        UNIT_ASSERT_VALUES_EQUAL("", dirtyMap->CheckInvariantsDebugOnly());
    }

    Y_UNIT_TEST(ShouldFlushPostponedWrittenRecordToEnabledHost)
    {
        auto vchunkConfig = MakeTestVChunkConfig();
        vchunkConfig.PromoteHost(3);
        auto dirtyMap = MakeDirtyMap(vchunkConfig);
        dirtyMap->SetReadablePrefixDebugOnly(3, DefaultBlockSize * 1024);

        const auto orphans = LeaveOrphanedSyncs(vchunkConfig, *dirtyMap);

        // Every enabled destination has a pending Sync over the range of the
        // newer record, so nothing is sent.
        vchunkConfig.DisableHost(3);
        dirtyMap->UpdateConfig(vchunkConfig, true);
        const auto key = MakeKey(20);
        WriteToPrimaryHosts(*dirtyMap, key, TBlockRange16::WithLength(10, 9));
        UNIT_ASSERT(dirtyMap->MakeFlushHint(1).GetAllHints().empty());

        // A DDisk without a pending Sync gets the record as soon as it is
        // enabled.
        vchunkConfig.EnableHost(3);
        dirtyMap->UpdateConfig(vchunkConfig, true);
        const auto hint3 = dirtyMap->MakeFlushHint(1);
        UNIT_ASSERT_VALUES_EQUAL(
            THostMask::MakeOne(3).Print(),
            GetDestinations(hint3, key).Print());
        UNIT_ASSERT(dirtyMap->MakeFlushHint(1).GetAllHints().empty());

        // The other DDisks get it once their pending Syncs complete.
        for (const auto& orphan: orphans) {
            dirtyMap->FlushFinished(orphan.Route, {orphan.Key}, {});
        }
        const auto hint = dirtyMap->MakeFlushHint(1);
        UNIT_ASSERT_VALUES_EQUAL(
            THostMask::MakeAll(3).Print(),
            GetDestinations(hint, key).Print());
        UNIT_ASSERT(dirtyMap->MakeFlushHint(1).GetAllHints().empty());
        UNIT_ASSERT_VALUES_EQUAL("", dirtyMap->CheckInvariantsDebugOnly());
    }

    Y_UNIT_TEST(ShouldStartRangeSyncAfterPendingFlushToReenabledHost)
    {
        auto vchunkConfig = MakeTestVChunkConfig();
        auto dirtyMap = MakeDirtyMap(vchunkConfig);

        const auto range = TBlockRange16::WithLength(10, 10);
        const auto key = MakeKey(10);
        WriteToPrimaryHosts(*dirtyMap, key, range);

        auto hint = dirtyMap->MakeFlushHint(1);
        UNIT_ASSERT(!hint.Empty());
        const THostRoute route0{
            .SourceHostIndex = 0,
            .DestinationHostIndex = 0};

        // DDisk 0 is disabled and enabled while the flush to it is pending.
        vchunkConfig.DisableHost(0);
        dirtyMap->UpdateConfig(vchunkConfig, true);
        vchunkConfig.EnableHost(0);
        dirtyMap->UpdateConfig(vchunkConfig, true);

        // A range sync of DDisk 0 waits until the pending Sync completes.
        auto sync = dirtyMap->BeginRangeSync(0, range);
        UNIT_ASSERT(!sync.ReadyToStart.HasValue());
        dirtyMap->FlushFinished(route0, {key}, {});
        UNIT_ASSERT(sync.ReadyToStart.HasValue());
        dirtyMap->EndRangeSync(sync.SyncId, false);
    }

    Y_UNIT_TEST(ShouldStartRangeSyncAfterWholeFlushBatchFinished)
    {
        const auto vchunkConfig = MakeTestVChunkConfig();
        auto dirtyMap = MakeDirtyMap(vchunkConfig);

        const auto keys = {MakeKey(10), MakeKey(20)};
        ui16 start = 10;
        for (const auto key: keys) {
            const auto range = TBlockRange16::WithLength(start, 10);
            WriteToPrimaryHosts(*dirtyMap, key, range);
            start += 10;
        }

        // Both records go to DDisk 0 in one Sync.
        auto hint = dirtyMap->MakeFlushHint(1);
        const THostRoute route0{
            .SourceHostIndex = 0,
            .DestinationHostIndex = 0};
        UNIT_ASSERT_VALUES_EQUAL(
            2,
            hint.GetAllHints().at(route0).Segments.size());

        // A range sync of DDisk 0 locks the DDisk range once it starts, as
        // the data copier does.
        const auto syncRange = TBlockRange16::WithLength(0, 100);
        auto sync = dirtyMap->BeginRangeSync(0, syncRange);
        UNIT_ASSERT(!sync.ReadyToStart.HasValue());
        sync.ReadyToStart.Subscribe(
            [&](const NThreading::TFuture<void>& f)
            {
                Y_UNUSED(f);
                auto handle = dirtyMap->LockDDiskRange(
                    syncRange,
                    MakeHostMask(true, false, false, false, false));
                dirtyMap->UnLockDDiskRange(handle);
            });

        dirtyMap->FlushFinished(
            route0,
            MakePBufferKeys(hint.GetAllHints().at(route0).Segments),
            {});
        UNIT_ASSERT(sync.ReadyToStart.HasValue());
        dirtyMap->EndRangeSync(sync.SyncId, false);
    }

    Y_UNIT_TEST(ShouldNotRequeueRequestedRecordsAfterFlushConfirmed)
    {
        const auto vchunkConfig = MakeTestVChunkConfig();
        auto dirtyMap = MakeDirtyMap(vchunkConfig);

        constexpr size_t batchSize = 10;
        for (ui16 i = 0; i < batchSize; ++i) {
            const auto key = MakeKey(10 + i);
            const auto range = TBlockRange16::WithLength(i * 10, 10);
            WriteToPrimaryHosts(*dirtyMap, key, range);
        }

        auto hint = dirtyMap->MakeFlushHint(batchSize);
        UNIT_ASSERT_VALUES_EQUAL(3, hint.GetAllHints().size());
        UNIT_ASSERT_VALUES_EQUAL(0, dirtyMap->GetFlushPendingCount());

        // One DDisk confirms the batch. Every record has been requested on
        // every DDisk, so none of them is ready to flush.
        const THostRoute route0{
            .SourceHostIndex = 0,
            .DestinationHostIndex = 0};
        dirtyMap->FlushFinished(
            route0,
            MakePBufferKeys(hint.GetAllHints().at(route0).Segments),
            {});
        UNIT_ASSERT_VALUES_EQUAL(0, dirtyMap->GetFlushPendingCount());

        // A single new record does not fill a batch.
        const auto key = MakeKey(100);
        const auto range = TBlockRange16::WithLength(200, 10);
        WriteToPrimaryHosts(*dirtyMap, key, range);
        UNIT_ASSERT_VALUES_EQUAL(
            "",
            dirtyMap->MakeFlushHint(batchSize).DebugPrint());
    }

    Y_UNIT_TEST(ShouldAllowEndRangeSyncFromStartTrigger)
    {
        const auto vchunkConfig = MakeTestVChunkConfig();
        auto dirtyMap = MakeDirtyMap(vchunkConfig);

        const auto range = TBlockRange16::WithLength(10, 10);
        const auto key = MakeKey(10);
        WriteToPrimaryHosts(*dirtyMap, key, range);
        auto hint = dirtyMap->MakeFlushHint(1);
        const THostRoute route0{
            .SourceHostIndex = 0,
            .DestinationHostIndex = 0};

        // Several range syncs of DDisk 0 wait for the Sync. Each one ends
        // as soon as it starts, as a copier with nothing to copy does.
        TVector<TSyncHint> syncs;
        for (ui16 i = 0; i < 8; ++i) {
            syncs.push_back(
                dirtyMap->BeginRangeSync(0, TBlockRange16::WithLength(i, 20)));
        }
        size_t started = 0;
        for (const auto& sync: syncs) {
            UNIT_ASSERT(!sync.ReadyToStart.HasValue());
            const ui64 syncId = sync.SyncId;
            sync.ReadyToStart.Subscribe(
                [&, syncId](const NThreading::TFuture<void>& f)
                {
                    Y_UNUSED(f);
                    ++started;
                    dirtyMap->EndRangeSync(syncId, true);
                });
        }

        dirtyMap->FlushFinished(route0, {key}, {});
        UNIT_ASSERT_VALUES_EQUAL(syncs.size(), started);
    }

    Y_UNIT_TEST(ShouldEraseOverlappingWritesInAscendingOrder)
    {
        const auto vchunkConfig = MakeTestVChunkConfig();
        auto dirtyMap = MakeDirtyMap(vchunkConfig);

        const auto range = TBlockRange16::WithLength(10, 10);
        const auto overlappingRange = TBlockRange16::WithLength(15, 10);
        const auto disjointRange = TBlockRange16::WithLength(100, 10);

        auto writeAndFlush = [&](ui64 lsn, TBlockRange16 writeRange)
        {
            dirtyMap->RegisterInflightWrite(MakeKey(lsn), writeRange);
            dirtyMap->WriteFinished(
                MakeKey(lsn),
                writeRange,
                MakeAnsweredHosts(MakePrimaryHosts(), MakePrimaryHosts()));
            FlushAll(dirtyMap->MakeFlushHint(1), *dirtyMap);
        };
        writeAndFlush(5, range);
        writeAndFlush(12, overlappingRange);
        writeAndFlush(20, disjointRange);

        // The newer overlapping record is not put into the same batch.
        auto eraseHints = dirtyMap->MakeEraseHint(1);
        UNIT_ASSERT_VALUES_EQUAL(
            "H0:1:5,1:20;"
            "H1:1:5,1:20;"
            "H2:1:5,1:20;",
            eraseHints.DebugPrint());

        // The newer overlapping record waits while the older one is being
        // erased.
        dirtyMap->EraseFinished(THostIndex{0}, {MakeKey(5), MakeKey(20)}, {});
        dirtyMap->EraseFinished(THostIndex{1}, {MakeKey(5), MakeKey(20)}, {});
        dirtyMap->EraseFinished(THostIndex{2}, {MakeKey(20)}, {MakeKey(5)});
        UNIT_ASSERT_VALUES_EQUAL(2, dirtyMap->GetInflightCount());

        // The failed erase is retried, the newer overlapping record still
        // waits.
        eraseHints = dirtyMap->MakeEraseHint(1);
        UNIT_ASSERT_VALUES_EQUAL("H2:1:5;", eraseHints.DebugPrint());

        dirtyMap->EraseFinished(THostIndex{2}, {MakeKey(5)}, {});
        eraseHints = dirtyMap->MakeEraseHint(1);
        UNIT_ASSERT_VALUES_EQUAL(
            "H0:1:12;"
            "H1:1:12;"
            "H2:1:12;",
            eraseHints.DebugPrint());
    }

    Y_UNIT_TEST(ShouldLockPBuffer)
    {
        const auto vchunkConfig = MakeTestVChunkConfig();
        auto dirtyMap = MakeDirtyMap(vchunkConfig);

        dirtyMap->RegisterInflightWrite(
            MakeKey(123),
            TBlockRange16::WithLength(10, 10));
        dirtyMap->WriteFinished(
            MakeKey(123),
            TBlockRange16::WithLength(10, 10),
            MakeAnsweredHosts(MakePrimaryHosts(), MakePrimaryHosts()));

        auto flushHint = dirtyMap->MakeFlushHint(1);
        UNIT_ASSERT_EQUAL(false, flushHint.Empty());
        FlushAll(flushHint, *dirtyMap);

        // Lock pbuffer
        dirtyMap->LockPBuffer(MakeKey(123));

        // Erase hints should not be generated when PBuffer is locked.
        auto eraseHints = dirtyMap->MakeEraseHint(1);
        UNIT_ASSERT_EQUAL(true, eraseHints.Empty());

        // UnLock pbuffer
        dirtyMap->UnlockPBuffer(MakeKey(123));

        // Erase hints should be generated when PBuffer is unlocked.
        eraseHints = dirtyMap->MakeEraseHint(1);
        UNIT_ASSERT_EQUAL(false, eraseHints.Empty());
    }

    Y_UNIT_TEST(ShouldLockDDisk)
    {
        const auto vchunkConfig = MakeTestVChunkConfig();
        auto dirtyMap = MakeDirtyMap(vchunkConfig);
        const THostMask mask = MakePrimaryHosts();

        // Lock range on DDisk (for reading).
        auto lockHandle =
            dirtyMap->LockDDiskRange(TBlockRange16::WithLength(5, 10), mask);

        // User write to overlapped with locked range.
        dirtyMap->RegisterInflightWrite(
            MakeKey(123),
            TBlockRange16::WithLength(10, 10));
        dirtyMap->WriteFinished(
            MakeKey(123),
            TBlockRange16::WithLength(10, 10),
            MakeAnsweredHosts(MakePrimaryHosts(), MakePrimaryHosts()));

        // Flush hints should not be generated when DDisk is locked.
        auto flushHint = dirtyMap->MakeFlushHint(1);
        UNIT_ASSERT_EQUAL(true, flushHint.Empty());

        // Unlock DDisk
        dirtyMap->UnLockDDiskRange(lockHandle);

        // FLush hints should be generated after DDisk is unlocked.
        auto eraseHints = dirtyMap->MakeEraseHint(1);
        UNIT_ASSERT_EQUAL(true, eraseHints.Empty());
    }

    Y_UNIT_TEST(ShouldRestoreCompletePBuffer)
    {
        const auto vchunkConfig = MakeTestVChunkConfig();
        auto dirtyMap = MakeDirtyMap(vchunkConfig);

        dirtyMap->RestorePBuffer(
            MakeKey(123),
            TBlockRange16::WithLength(10, 10),
            THostIndex{0});
        dirtyMap->RestorePBuffer(
            MakeKey(123),
            TBlockRange16::WithLength(10, 10),
            THostIndex{1});
        dirtyMap->RestorePBuffer(
            MakeKey(123),
            TBlockRange16::WithLength(10, 10),
            THostIndex{2});

        // Flush hints should be generated when has quorum PBuffers.
        auto flushHint = dirtyMap->MakeFlushHint(1);
        UNIT_ASSERT_EQUAL(false, flushHint.Empty());

        UNIT_ASSERT_VALUES_EQUAL(
            "H0->H0:1:123[10..19];"
            "H1->H1:1:123[10..19];"
            "H2->H2:1:123[10..19];",
            flushHint.DebugPrint());
    }

    Y_UNIT_TEST(ShouldRestoreOverCompletePBuffer)
    {
        const auto vchunkConfig = MakeTestVChunkConfig();
        auto dirtyMap = MakeDirtyMap(vchunkConfig);

        // Block written to four PBuffers
        dirtyMap->RestorePBuffer(
            MakeKey(123),
            TBlockRange16::WithLength(10, 10),
            THostIndex{0});
        dirtyMap->RestorePBuffer(
            MakeKey(123),
            TBlockRange16::WithLength(10, 10),
            THostIndex{1});
        dirtyMap->RestorePBuffer(
            MakeKey(123),
            TBlockRange16::WithLength(10, 10),
            THostIndex{2});
        dirtyMap->RestorePBuffer(
            MakeKey(123),
            TBlockRange16::WithLength(10, 10),
            THostIndex{3});

        // Flush hints should be generated when has quorum PBuffers.
        auto flushHint = dirtyMap->MakeFlushHint(1);
        UNIT_ASSERT_EQUAL(false, flushHint.Empty());

        UNIT_ASSERT_VALUES_EQUAL(
            "H0->H0:1:123[10..19];"
            "H1->H1:1:123[10..19];"
            "H2->H2:1:123[10..19];",
            flushHint.DebugPrint());

        auto readHint =
            dirtyMap->MakeReadHint(TBlockRange16::WithLength(10, 10));
        UNIT_ASSERT_VALUES_EQUAL(
            "1:123{[H0,H1,H2,H3][10..19][0..9]};",
            readHint.DebugPrint());

        for (THostIndex h:
             {THostIndex{0}, THostIndex{1}, THostIndex{2}, THostIndex{3}})
        {
            auto counters = dirtyMap->GetPBufferCounters(h);
            UNIT_ASSERT_VALUES_EQUAL(1, counters.Current.Count);
            UNIT_ASSERT_VALUES_EQUAL(40960, counters.Current.Size);
            UNIT_ASSERT_VALUES_EQUAL(1, counters.Total.Count);
            UNIT_ASSERT_VALUES_EQUAL(40960, counters.Total.Size);
        }
    }

    Y_UNIT_TEST(ShouldFlushFromHandOff)
    {
        const auto vchunkConfig = MakeTestVChunkConfig();
        auto dirtyMap = MakeDirtyMap(vchunkConfig);

        // Block written to two primary PBuffers and one hand-off PBuffer
        dirtyMap->RestorePBuffer(
            MakeKey(123),
            TBlockRange16::WithLength(10, 10),
            THostIndex{1});
        dirtyMap->RestorePBuffer(
            MakeKey(123),
            TBlockRange16::WithLength(10, 10),
            THostIndex{2});
        dirtyMap->RestorePBuffer(
            MakeKey(123),
            TBlockRange16::WithLength(10, 10),
            THostIndex{3});

        // Flush hints should be generated when has quorum PBuffers.
        auto flushHint = dirtyMap->MakeFlushHint(1);
        UNIT_ASSERT_EQUAL(false, flushHint.Empty());

        UNIT_ASSERT_VALUES_EQUAL(
            "H1->H0:1:123[10..19];"
            "H1->H1:1:123[10..19];"
            "H2->H2:1:123[10..19];",
            flushHint.DebugPrint());

        auto readHint =
            dirtyMap->MakeReadHint(TBlockRange16::WithLength(10, 10));
        UNIT_ASSERT_VALUES_EQUAL(
            "1:123{[H1,H2,H3][10..19][0..9]};",
            readHint.DebugPrint());
    }

    Y_UNIT_TEST(ShouldReadFromDDiskIfRangeIsNotCoveredByInflightRange)
    {
        const auto vchunkConfig = MakeTestVChunkConfig();
        auto dirtyMap = MakeDirtyMap(vchunkConfig);

        dirtyMap->RegisterInflightWrite(
            MakeKey(123),
            TBlockRange16::WithLength(0, 100));
        dirtyMap->WriteFinished(
            MakeKey(123),
            TBlockRange16::WithLength(0, 100),
            MakeAnsweredHosts(MakePrimaryHosts(), MakePrimaryHosts()));

        auto flushHint = dirtyMap->MakeFlushHint(1);
        UNIT_ASSERT_VALUES_EQUAL(
            "H0->H0:1:123[0..99];"
            "H1->H1:1:123[0..99];"
            "H2->H2:1:123[0..99];",
            flushHint.DebugPrint());
        FlushAll(flushHint, *dirtyMap);

        auto eraseHints = dirtyMap->MakeEraseHint(1);
        UNIT_ASSERT_VALUES_EQUAL(
            "H0:1:123;"
            "H1:1:123;"
            "H2:1:123;",
            eraseHints.DebugPrint());

        dirtyMap->EraseFinished(THostIndex{0}, {MakeKey(123)}, {});

        dirtyMap->RegisterInflightWrite(
            MakeKey(124),
            TBlockRange16::WithLength(10, 10));
        dirtyMap->WriteFinished(
            MakeKey(124),
            TBlockRange16::WithLength(10, 10),
            MakeAnsweredHosts(MakePrimaryHosts(), MakePrimaryHosts()));

        // lsn 123 is post-flush (FromDDisk) over [0..99]; lsn 124 is in
        // PBuffer over [10..19]. The read should be split into three hints:
        // DDisk(lsn=123) for [0..9] and [20..99], PBuffer(lsn=124) for the
        // overlapped [10..19]. Reading the whole range from DDisk would
        // return stale data for [10..19].
        auto readHint =
            dirtyMap->MakeReadHint(TBlockRange16::WithLength(0, 100));
        UNIT_ASSERT_VALUES_EQUAL(
            "0{[H0,H1,H2][0..9][0..9]};"
            "1:124{[H0,H1,H2][10..19][10..19]};"
            "0{[H0,H1,H2][20..99][20..99]};",
            readHint.DebugPrint());
    }

    Y_UNIT_TEST(ReadShouldWaitPBufferRestore)
    {
        const auto vchunkConfig = MakeTestVChunkConfig();
        auto dirtyMap = MakeDirtyMap(vchunkConfig);

        dirtyMap->RestorePBuffer(
            MakeKey(123),
            TBlockRange16::WithLength(10, 10),
            THostIndex{0});
        auto readHint1 =
            dirtyMap->MakeReadHint(TBlockRange16::WithLength(10, 10));
        UNIT_ASSERT_VALUES_EQUAL("WaitReady:NotReady", readHint1.DebugPrint());
        UNIT_ASSERT_VALUES_EQUAL(false, readHint1.WaitReady.IsReady());

        dirtyMap->RestorePBuffer(
            MakeKey(123),
            TBlockRange16::WithLength(10, 10),
            THostIndex{1});
        auto readHint2 =
            dirtyMap->MakeReadHint(TBlockRange16::WithLength(10, 10));
        UNIT_ASSERT_VALUES_EQUAL("WaitReady:NotReady", readHint2.DebugPrint());
        UNIT_ASSERT_VALUES_EQUAL(false, readHint2.WaitReady.IsReady());

        dirtyMap->RestorePBuffer(
            MakeKey(123),
            TBlockRange16::WithLength(10, 10),
            THostIndex{2});
        auto readHint3 =
            dirtyMap->MakeReadHint(TBlockRange16::WithLength(10, 10));
        UNIT_ASSERT_VALUES_EQUAL(
            "1:123{[H0,H1,H2][10..19][0..9]};",
            readHint3.DebugPrint());

        UNIT_ASSERT_VALUES_EQUAL(true, readHint1.WaitReady.IsReady());
        UNIT_ASSERT_VALUES_EQUAL(true, readHint2.WaitReady.IsReady());
    }

    Y_UNIT_TEST(ShouldReadHintsTwoSequentialNonOverlappingInflightRanges)
    {
        const auto vchunkConfig = MakeTestVChunkConfig();
        auto dirtyMap = MakeDirtyMap(vchunkConfig);

        dirtyMap->RegisterInflightWrite(
            MakeKey(100),
            TBlockRange16::WithLength(10, 10));
        dirtyMap->WriteFinished(
            MakeKey(100),
            TBlockRange16::WithLength(10, 10),
            MakeAnsweredHosts(MakePrimaryHosts(), MakePrimaryHosts()));

        dirtyMap->RegisterInflightWrite(
            MakeKey(200),
            TBlockRange16::WithLength(30, 10));
        dirtyMap->WriteFinished(
            MakeKey(200),
            TBlockRange16::WithLength(30, 10),
            MakeAnsweredHosts(MakePrimaryHosts(), MakePrimaryHosts()));

        auto readHint =
            dirtyMap->MakeReadHint(TBlockRange16::WithLength(0, 50));

        UNIT_ASSERT_VALUES_EQUAL(5, readHint.RangeHints.size());
        UNIT_ASSERT_VALUES_EQUAL(
            "0{[H0,H1,H2][0..9][0..9]};"
            "1:100{[H0,H1,H2][10..19][10..19]};"
            "0{[H0,H1,H2][20..29][20..29]};"
            "1:200{[H0,H1,H2][30..39][30..39]};"
            "0{[H0,H1,H2][40..49][40..49]};",
            readHint.DebugPrint());
    }

    Y_UNIT_TEST(ShouldReadHintsTwoFullyOverlappingInflightRanges)
    {
        const auto vchunkConfig = MakeTestVChunkConfig();
        auto dirtyMap = MakeDirtyMap(vchunkConfig);

        dirtyMap->RegisterInflightWrite(
            MakeKey(100),
            TBlockRange16::WithLength(10, 41));
        dirtyMap->WriteFinished(
            MakeKey(100),
            TBlockRange16::WithLength(10, 41),
            MakeAnsweredHosts(MakePrimaryHosts(), MakePrimaryHosts()));

        dirtyMap->RegisterInflightWrite(
            MakeKey(200),
            TBlockRange16::WithLength(20, 11));
        dirtyMap->WriteFinished(
            MakeKey(200),
            TBlockRange16::WithLength(20, 11),
            MakeAnsweredHosts(MakePrimaryHosts(), MakePrimaryHosts()));

        auto readHint =
            dirtyMap->MakeReadHint(TBlockRange16::WithLength(10, 41));

        UNIT_ASSERT_VALUES_EQUAL(3, readHint.RangeHints.size());
        UNIT_ASSERT_VALUES_EQUAL(
            "1:100{[H0,H1,H2][10..19][0..9]};"
            "1:200{[H0,H1,H2][20..30][10..20]};"
            "1:100{[H0,H1,H2][31..50][21..40]};",
            readHint.DebugPrint());

        dirtyMap->RegisterInflightWrite(
            MakeKey(300),
            TBlockRange16::WithLength(0, 50));
        dirtyMap->WriteFinished(
            MakeKey(300),
            TBlockRange16::WithLength(0, 50),
            MakeAnsweredHosts(MakePrimaryHosts(), MakePrimaryHosts()));
        readHint = dirtyMap->MakeReadHint(TBlockRange16::WithLength(5, 40));

        UNIT_ASSERT_VALUES_EQUAL(1, readHint.RangeHints.size());
        UNIT_ASSERT_VALUES_EQUAL(
            "1:300{[H0,H1,H2][5..44][0..39]};",
            readHint.DebugPrint());
    }

    Y_UNIT_TEST(ShouldReadHintsTwoPartiallyOverlappingInflightRanges)
    {
        const auto vchunkConfig = MakeTestVChunkConfig();
        auto dirtyMap = MakeDirtyMap(vchunkConfig);

        dirtyMap->RegisterInflightWrite(
            MakeKey(100),
            TBlockRange16::WithLength(10, 21));
        dirtyMap->WriteFinished(
            MakeKey(100),
            TBlockRange16::WithLength(10, 21),
            MakeAnsweredHosts(MakePrimaryHosts(), MakePrimaryHosts()));

        dirtyMap->RegisterInflightWrite(
            MakeKey(200),
            TBlockRange16::WithLength(25, 21));
        dirtyMap->WriteFinished(
            MakeKey(200),
            TBlockRange16::WithLength(25, 21),
            MakeAnsweredHosts(MakePrimaryHosts(), MakePrimaryHosts()));

        auto readHint =
            dirtyMap->MakeReadHint(TBlockRange16::WithLength(10, 36));

        UNIT_ASSERT_VALUES_EQUAL(2, readHint.RangeHints.size());
        UNIT_ASSERT_VALUES_EQUAL(
            "1:100{[H0,H1,H2][10..24][0..14]};"
            "1:200{[H0,H1,H2][25..45][15..35]};",
            readHint.DebugPrint());
    }

    Y_UNIT_TEST(ShouldReadHintsThreeOverlappingInflightRanges)
    {
        const auto vchunkConfig = MakeTestVChunkConfig();
        auto dirtyMap = MakeDirtyMap(vchunkConfig);

        dirtyMap->RegisterInflightWrite(
            MakeKey(100),
            TBlockRange16::WithLength(10, 41));
        dirtyMap->WriteFinished(
            MakeKey(100),
            TBlockRange16::WithLength(10, 41),
            MakeAnsweredHosts(MakePrimaryHosts(), MakePrimaryHosts()));

        dirtyMap->RegisterInflightWrite(
            MakeKey(150),
            TBlockRange16::WithLength(20, 21));
        dirtyMap->WriteFinished(
            MakeKey(150),
            TBlockRange16::WithLength(20, 21),
            MakeAnsweredHosts(MakePrimaryHosts(), MakePrimaryHosts()));

        dirtyMap->RegisterInflightWrite(
            MakeKey(200),
            TBlockRange16::WithLength(30, 6));
        dirtyMap->WriteFinished(
            MakeKey(200),
            TBlockRange16::WithLength(30, 6),
            MakeAnsweredHosts(MakePrimaryHosts(), MakePrimaryHosts()));

        auto readHint =
            dirtyMap->MakeReadHint(TBlockRange16::WithLength(10, 41));

        UNIT_ASSERT_VALUES_EQUAL(5, readHint.RangeHints.size());
        UNIT_ASSERT_VALUES_EQUAL(
            "1:100{[H0,H1,H2][10..19][0..9]};"
            "1:150{[H0,H1,H2][20..29][10..19]};"
            "1:200{[H0,H1,H2][30..35][20..25]};"
            "1:150{[H0,H1,H2][36..40][26..30]};"
            "1:100{[H0,H1,H2][41..50][31..40]};",
            readHint.DebugPrint());
    }

    Y_UNIT_TEST(ShouldReadHintsRangeWithEdgesOfRequest)
    {
        const auto vchunkConfig = MakeTestVChunkConfig();
        auto dirtyMap = MakeDirtyMap(vchunkConfig);

        dirtyMap->RegisterInflightWrite(
            MakeKey(100),
            TBlockRange16::WithLength(10, 10));
        dirtyMap->WriteFinished(
            MakeKey(100),
            TBlockRange16::WithLength(10, 10),
            MakeAnsweredHosts(MakePrimaryHosts(), MakePrimaryHosts()));

        auto readHint =
            dirtyMap->MakeReadHint(TBlockRange16::WithLength(10, 10));

        UNIT_ASSERT_VALUES_EQUAL(1, readHint.RangeHints.size());
        UNIT_ASSERT_VALUES_EQUAL(
            "1:100{[H0,H1,H2][10..19][0..9]};",
            readHint.DebugPrint());
    }

    Y_UNIT_TEST(ShouldReadHintsRangeWithSameStart)
    {
        const auto vchunkConfig = MakeTestVChunkConfig();
        auto dirtyMap = MakeDirtyMap(vchunkConfig);

        dirtyMap->RegisterInflightWrite(
            MakeKey(100),
            TBlockRange16::WithLength(10, 100));
        dirtyMap->WriteFinished(
            MakeKey(100),
            TBlockRange16::WithLength(10, 100),
            MakeAnsweredHosts(MakePrimaryHosts(), MakePrimaryHosts()));

        dirtyMap->RegisterInflightWrite(
            MakeKey(200),
            TBlockRange16::WithLength(10, 40));
        dirtyMap->WriteFinished(
            MakeKey(200),
            TBlockRange16::WithLength(10, 40),
            MakeAnsweredHosts(MakePrimaryHosts(), MakePrimaryHosts()));

        auto readHint =
            dirtyMap->MakeReadHint(TBlockRange16::WithLength(0, 100));

        UNIT_ASSERT_VALUES_EQUAL(3, readHint.RangeHints.size());
        UNIT_ASSERT_VALUES_EQUAL(
            "0{[H0,H1,H2][0..9][0..9]};"
            "1:200{[H0,H1,H2][10..49][10..49]};"
            "1:100{[H0,H1,H2][50..99][50..99]};",
            readHint.DebugPrint());
    }

    Y_UNIT_TEST(ShouldReadHintsManyConsecutiveRanges)
    {
        const auto vchunkConfig = MakeTestVChunkConfig();
        auto dirtyMap = MakeDirtyMap(vchunkConfig);

        const int lsnsCount = 100;
        for (int i = 1; i <= lsnsCount; ++i) {
            dirtyMap->RegisterInflightWrite(
                MakeKey(i),
                TBlockRange16::WithLength(i, 1));
            dirtyMap->WriteFinished(
                MakeKey(i),
                TBlockRange16::WithLength(i, 1),
                MakeAnsweredHosts(MakePrimaryHosts(), MakePrimaryHosts()));
        }

        auto readHint =
            dirtyMap->MakeReadHint(TBlockRange16::WithLength(0, lsnsCount + 1));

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
        auto dirtyMap = MakeDirtyMap(vchunkConfig);

        dirtyMap->RegisterInflightWrite(
            MakeKey(100),
            TBlockRange16::WithLength(10, 21));
        dirtyMap->WriteFinished(
            MakeKey(100),
            TBlockRange16::WithLength(10, 21),
            MakeAnsweredHosts(MakePrimaryHosts(), MakePrimaryHosts()));

        dirtyMap->RegisterInflightWrite(
            MakeKey(200),
            TBlockRange16::WithLength(25, 21));
        dirtyMap->WriteFinished(
            MakeKey(200),
            TBlockRange16::WithLength(25, 21),
            MakeAnsweredHosts(MakePrimaryHosts(), MakePrimaryHosts()));

        dirtyMap->RegisterInflightWrite(
            MakeKey(300),
            TBlockRange16::WithLength(40, 21));
        dirtyMap->WriteFinished(
            MakeKey(300),
            TBlockRange16::WithLength(40, 21),
            MakeAnsweredHosts(MakePrimaryHosts(), MakePrimaryHosts()));

        auto readHint =
            dirtyMap->MakeReadHint(TBlockRange16::WithLength(10, 51));

        UNIT_ASSERT_VALUES_EQUAL(3, readHint.RangeHints.size());
        UNIT_ASSERT_VALUES_EQUAL(
            "1:100{[H0,H1,H2][10..24][0..14]};"
            "1:200{[H0,H1,H2][25..39][15..29]};"
            "1:300{[H0,H1,H2][40..60][30..50]};",
            readHint.DebugPrint());
    }

    Y_UNIT_TEST(ShouldReadHintsFewRangesInsideOfDDiskData)
    {
        const auto vchunkConfig = MakeTestVChunkConfig();
        auto dirtyMap = MakeDirtyMap(vchunkConfig);

        dirtyMap->RegisterInflightWrite(
            MakeKey(100),
            TBlockRange16::WithLength(10, 6));
        dirtyMap->WriteFinished(
            MakeKey(100),
            TBlockRange16::WithLength(10, 6),
            MakeAnsweredHosts(MakePrimaryHosts(), MakePrimaryHosts()));

        dirtyMap->RegisterInflightWrite(
            MakeKey(200),
            TBlockRange16::WithLength(25, 6));
        dirtyMap->WriteFinished(
            MakeKey(200),
            TBlockRange16::WithLength(25, 6),
            MakeAnsweredHosts(MakePrimaryHosts(), MakePrimaryHosts()));

        dirtyMap->RegisterInflightWrite(
            MakeKey(300),
            TBlockRange16::WithLength(45, 6));
        dirtyMap->WriteFinished(
            MakeKey(300),
            TBlockRange16::WithLength(45, 6),
            MakeAnsweredHosts(MakePrimaryHosts(), MakePrimaryHosts()));

        auto readHint =
            dirtyMap->MakeReadHint(TBlockRange16::WithLength(0, 61));

        UNIT_ASSERT_VALUES_EQUAL(7, readHint.RangeHints.size());
        UNIT_ASSERT_VALUES_EQUAL(
            "0{[H0,H1,H2][0..9][0..9]};"
            "1:100{[H0,H1,H2][10..15][10..15]};"
            "0{[H0,H1,H2][16..24][16..24]};"
            "1:200{[H0,H1,H2][25..30][25..30]};"
            "0{[H0,H1,H2][31..44][31..44]};"
            "1:300{[H0,H1,H2][45..50][45..50]};"
            "0{[H0,H1,H2][51..60][51..60]};",
            readHint.DebugPrint());
    }

    Y_UNIT_TEST(ShouldReadHintsFewBiggerLsnsInsideOfOneSmaller)
    {
        const auto vchunkConfig = MakeTestVChunkConfig();
        auto dirtyMap = MakeDirtyMap(vchunkConfig);

        dirtyMap->RegisterInflightWrite(
            MakeKey(100),
            TBlockRange16::WithLength(10, 91));
        dirtyMap->WriteFinished(
            MakeKey(100),
            TBlockRange16::WithLength(10, 91),
            MakeAnsweredHosts(MakePrimaryHosts(), MakePrimaryHosts()));

        dirtyMap->RegisterInflightWrite(
            MakeKey(200),
            TBlockRange16::WithLength(20, 6));
        dirtyMap->WriteFinished(
            MakeKey(200),
            TBlockRange16::WithLength(20, 6),
            MakeAnsweredHosts(MakePrimaryHosts(), MakePrimaryHosts()));

        dirtyMap->RegisterInflightWrite(
            MakeKey(300),
            TBlockRange16::WithLength(40, 6));
        dirtyMap->WriteFinished(
            MakeKey(300),
            TBlockRange16::WithLength(40, 6),
            MakeAnsweredHosts(MakePrimaryHosts(), MakePrimaryHosts()));

        dirtyMap->RegisterInflightWrite(
            MakeKey(400),
            TBlockRange16::WithLength(70, 6));
        dirtyMap->WriteFinished(
            MakeKey(400),
            TBlockRange16::WithLength(70, 6),
            MakeAnsweredHosts(MakePrimaryHosts(), MakePrimaryHosts()));

        auto readHint =
            dirtyMap->MakeReadHint(TBlockRange16::WithLength(10, 91));

        UNIT_ASSERT_VALUES_EQUAL(7, readHint.RangeHints.size());
        UNIT_ASSERT_VALUES_EQUAL(
            "1:100{[H0,H1,H2][10..19][0..9]};"
            "1:200{[H0,H1,H2][20..25][10..15]};"
            "1:100{[H0,H1,H2][26..39][16..29]};"
            "1:300{[H0,H1,H2][40..45][30..35]};"
            "1:100{[H0,H1,H2][46..69][36..59]};"
            "1:400{[H0,H1,H2][70..75][60..65]};"
            "1:100{[H0,H1,H2][76..100][66..90]};",
            readHint.DebugPrint());
    }

    Y_UNIT_TEST(ShouldReadHintsReturnDDiskWhenNoQuorum)
    {
        const auto vchunkConfig = MakeTestVChunkConfig();
        auto dirtyMap = MakeDirtyMap(vchunkConfig);

        auto inflightCounterBeforeWrite = dirtyMap->GetInflightCount();
        dirtyMap->RegisterInflightWrite(
            MakeKey(100),
            TBlockRange16::WithLength(10, 41));
        dirtyMap->WriteFinished(
            MakeKey(100),
            TBlockRange16::WithLength(10, 41),
            MakeAnsweredHosts(
                MakePrimaryHosts(),
                MakeHostMask(true, true, false, false, false)));

        // write result with no quorum is skipped
        UNIT_ASSERT_VALUES_EQUAL(
            inflightCounterBeforeWrite,
            dirtyMap->GetInflightCount());

        auto readHint =
            dirtyMap->MakeReadHint(TBlockRange16::WithLength(10, 41));

        UNIT_ASSERT_VALUES_EQUAL(1, readHint.RangeHints.size());
        UNIT_ASSERT_VALUES_EQUAL(
            "0{[H0,H1,H2][10..50][0..40]};",
            readHint.DebugPrint());

        dirtyMap->RegisterInflightWrite(
            MakeKey(200),
            TBlockRange16::WithLength(10, 41));
        dirtyMap->WriteFinished(
            MakeKey(200),
            TBlockRange16::WithLength(10, 41),
            MakeAnsweredHosts(
                MakePrimaryHosts(),
                MakeHostMask(true, true, true, false, false)));
        auto readHint1 =
            dirtyMap->MakeReadHint(TBlockRange16::WithLength(10, 41));
        UNIT_ASSERT_VALUES_EQUAL(1, readHint1.RangeHints.size());
        UNIT_ASSERT_VALUES_EQUAL(
            "1:200{[H0,H1,H2][10..50][0..40]};",
            readHint1.DebugPrint());
    }

    Y_UNIT_TEST(ShouldReadFromDDiskDuringPendingWrite)
    {
        const auto vchunkConfig = MakeTestVChunkConfig();
        auto dirtyMap = MakeDirtyMap(vchunkConfig);

        // Register a pending write (no PBuffer acknowledgement yet).
        dirtyMap->RegisterInflightWrite(
            MakeKey(123),
            TBlockRange16::WithLength(10, 10));

        // A read during pending write should see DDisk data (Lsn=0),
        // not the unacknowledged PBuffer data.
        auto readHint =
            dirtyMap->MakeReadHint(TBlockRange16::WithLength(10, 10));
        UNIT_ASSERT_VALUES_EQUAL(
            "0{[H0,H1,H2][10..19][0..9]};",
            readHint.DebugPrint());
        UNIT_ASSERT_VALUES_EQUAL(1, dirtyMap->GetInflightCount());

        // Complete the write. Now reads should see PBuffer data.
        dirtyMap->WriteFinished(
            MakeKey(123),
            TBlockRange16::WithLength(10, 10),
            MakeAnsweredHosts(MakePrimaryHosts(), MakePrimaryHosts()));

        readHint = dirtyMap->MakeReadHint(TBlockRange16::WithLength(10, 10));
        UNIT_ASSERT_VALUES_EQUAL(
            "1:123{[H0,H1,H2][10..19][0..9]};",
            readHint.DebugPrint());
    }

    Y_UNIT_TEST(ShouldReadFromPBufferDuringPendingWriteWithExistingInflight)
    {
        const auto vchunkConfig = MakeTestVChunkConfig();
        auto dirtyMap = MakeDirtyMap(vchunkConfig);

        // First write completes normally.
        dirtyMap->RegisterInflightWrite(
            MakeKey(100),
            TBlockRange16::WithLength(10, 10));
        dirtyMap->WriteFinished(
            MakeKey(100),
            TBlockRange16::WithLength(10, 10),
            MakeAnsweredHosts(MakePrimaryHosts(), MakePrimaryHosts()));

        // Second write overlaps and is pending.
        dirtyMap->RegisterInflightWrite(
            MakeKey(200),
            TBlockRange16::WithLength(10, 10));

        // Actually, the pending write (Lsn=200) overlaps the completed one
        // (Lsn=100) — the latest Lsn wins, and since Lsn 200 is in
        // PBufferPendingWrite state, it returns PBuffer read.
        auto readHint =
            dirtyMap->MakeReadHint(TBlockRange16::WithLength(10, 10));
        UNIT_ASSERT_VALUES_EQUAL(
            "1:100{[H0,H1,H2][10..19][0..9]};",
            readHint.DebugPrint());

        // Complete the second write.
        dirtyMap->WriteFinished(
            MakeKey(200),
            TBlockRange16::WithLength(10, 10),
            MakeAnsweredHosts(MakePrimaryHosts(), MakePrimaryHosts()));

        readHint = dirtyMap->MakeReadHint(TBlockRange16::WithLength(10, 10));
        UNIT_ASSERT_VALUES_EQUAL(
            "1:200{[H0,H1,H2][10..19][0..9]};",
            readHint.DebugPrint());
    }

    Y_UNIT_TEST(ShouldLeaveDisabledHostToRestoreBarrier)
    {
        auto vchunkConfig = MakeTestVChunkConfig();
        auto dirtyMap = MakeDirtyMap(vchunkConfig);

        const THostMask requested = MakePrimaryHosts();
        const THostMask confirmed = MakePrimaryHosts();

        dirtyMap->RegisterInflightWrite(
            MakeKey(123),
            TBlockRange16::WithLength(10, 10));
        dirtyMap->WriteFinished(
            MakeKey(123),
            TBlockRange16::WithLength(10, 10),
            MakeAnsweredHosts(requested, confirmed));

        // Flush all hosts.
        auto flushHint = dirtyMap->MakeFlushHint(1);
        FlushAll(flushHint, *dirtyMap);

        // Disable host 0 before erase.
        vchunkConfig.DisableHost(0);
        dirtyMap->UpdateConfig(vchunkConfig, true);

        // Erase hints should only include enabled hosts.
        auto eraseHints = dirtyMap->MakeEraseHint(1);
        UNIT_ASSERT_VALUES_EQUAL(
            "H1:1:123;"
            "H2:1:123;",
            eraseHints.DebugPrint());
        EraseAll(eraseHints, *dirtyMap);

        // The disabled host's copy is left to the restore barrier: the record
        // stays until the restore barrier is persisted.
        UNIT_ASSERT_VALUES_EQUAL(1, dirtyMap->GetInflightCount());
        UNIT_ASSERT_VALUES_EQUAL(
            MakeKey(123).Print(),
            dirtyMap->GetTargetRestoreBarrier().Print());
        UNIT_ASSERT_VALUES_EQUAL(true, dirtyMap->NeedPersist());

        dirtyMap->StatePersisted(
            dirtyMap->GetCurrentGeneration(),
            dirtyMap->GetTargetRestoreBarrier());
        UNIT_ASSERT_VALUES_EQUAL(0, dirtyMap->GetInflightCount());
    }

    Y_UNIT_TEST(ShouldSkipRestoredCopiesBelowRestoreBarrier)
    {
        const auto vchunkConfig = MakeTestVChunkConfig();

        TDirtyMapStateProto state;
        state.MutableRestoreBarrier()->SetGeneration(MakeKey(5).Generation);
        state.MutableRestoreBarrier()->SetLsn(MakeKey(5).Lsn);
        auto dirtyMap = std::make_shared<TBlocksDirtyMap>(
            CreateArenaAllocatorPool(),
            vchunkConfig,
            true,
            state,
            DefaultBlockSize,
            GetVChunkBlockCount(DefaultBlockSize, DefaultVChunkSize));

        const auto range = TBlockRange16::WithLength(10, 10);

        // Copies at or below the restore barrier are garbage and are not
        // restored.
        dirtyMap->RestorePBuffer(MakeKey(4), range, THostIndex{0});
        dirtyMap->RestorePBuffer(MakeKey(5), range, THostIndex{2});
        UNIT_ASSERT_VALUES_EQUAL(0, dirtyMap->GetInflightCount());

        // A copy above the restore barrier is restored as usual.
        dirtyMap->RestorePBuffer(MakeKey(6), range, THostIndex{0});
        UNIT_ASSERT_VALUES_EQUAL(1, dirtyMap->GetInflightCount());
    }

    Y_UNIT_TEST(ShouldNotRaiseRestoreBarrierAboveUnflushedRecord)
    {
        auto vchunkConfig = MakeTestVChunkConfig();
        auto dirtyMap = MakeDirtyMap(vchunkConfig);

        const auto range = TBlockRange16::WithLength(10, 10);
        const auto otherRange = TBlockRange16::WithLength(100, 10);

        // lsn 3 is pending: its data may live only in PBuffers.
        dirtyMap->RegisterInflightWrite(MakeKey(3), range);

        // lsn 5 is written and flushed, then H2 gets disabled before the
        // erase: its copy is left to the restore barrier.
        dirtyMap->RegisterInflightWrite(MakeKey(5), otherRange);
        dirtyMap->WriteFinished(
            MakeKey(5),
            otherRange,
            MakeAnsweredHosts(MakePrimaryHosts(), MakePrimaryHosts()));
        FlushAll(dirtyMap->MakeFlushHint(1), *dirtyMap);
        vchunkConfig.DisableHost(2);
        dirtyMap->UpdateConfig(vchunkConfig, true);
        auto eraseHints = dirtyMap->MakeEraseHint(1);
        UNIT_ASSERT_VALUES_EQUAL("H0:1:5;H1:1:5;", eraseHints.DebugPrint());
        EraseAll(eraseHints, *dirtyMap);
        UNIT_ASSERT_VALUES_EQUAL(2, dirtyMap->GetInflightCount());

        // A barrier over lsn 5 would drop lsn 3 on restore: no target yet.
        UNIT_ASSERT_VALUES_EQUAL(
            TPBufferKey{}.Print(),
            dirtyMap->GetTargetRestoreBarrier().Print());

        // lsn 3 got no quorum and is dropped: lsn 5 can go under the restore
        // barrier.
        dirtyMap->WriteFinished(
            MakeKey(3),
            range,
            MakeAnsweredHosts(
                MakePrimaryHosts(),
                MakeHostMask(true, false, false, false, false)));
        UNIT_ASSERT_VALUES_EQUAL(1, dirtyMap->GetInflightCount());
        UNIT_ASSERT_VALUES_EQUAL(
            MakeKey(5).Print(),
            dirtyMap->GetTargetRestoreBarrier().Print());

        dirtyMap->StatePersisted(
            dirtyMap->GetCurrentGeneration(),
            dirtyMap->GetTargetRestoreBarrier());
        UNIT_ASSERT_VALUES_EQUAL(0, dirtyMap->GetInflightCount());
    }

    Y_UNIT_TEST(ShouldCoalesceTargetRestoreBarriers)
    {
        auto vchunkConfig = MakeTestVChunkConfig();
        auto dirtyMap = MakeDirtyMap(vchunkConfig);

        const auto range = TBlockRange16::WithLength(10, 10);
        const auto otherRange = TBlockRange16::WithLength(100, 10);

        for (const auto [lsn, r]: {std::pair{5, range}, {7, otherRange}}) {
            dirtyMap->RegisterInflightWrite(MakeKey(lsn), r);
            dirtyMap->WriteFinished(
                MakeKey(lsn),
                r,
                MakeAnsweredHosts(MakePrimaryHosts(), MakePrimaryHosts()));
        }
        FlushAll(dirtyMap->MakeFlushHint(2), *dirtyMap);

        // H2 is disabled before the erase: both records wait for the restore
        // barrier.
        vchunkConfig.DisableHost(2);
        dirtyMap->UpdateConfig(vchunkConfig, true);
        EraseAll(dirtyMap->MakeEraseHint(1), *dirtyMap);
        UNIT_ASSERT_VALUES_EQUAL(2, dirtyMap->GetInflightCount());

        // One target covers both.
        UNIT_ASSERT_VALUES_EQUAL(
            MakeKey(7).Print(),
            dirtyMap->GetTargetRestoreBarrier().Print());

        dirtyMap->StatePersisted(
            dirtyMap->GetCurrentGeneration(),
            dirtyMap->GetTargetRestoreBarrier());
        UNIT_ASSERT_VALUES_EQUAL(0, dirtyMap->GetInflightCount());
    }

    Y_UNIT_TEST(ShouldApplyPersistedRestoreBarrierBelowTarget)
    {
        auto vchunkConfig = MakeTestVChunkConfig();
        auto dirtyMap = MakeDirtyMap(vchunkConfig);

        const auto range = TBlockRange16::WithLength(10, 10);
        const auto otherRange = TBlockRange16::WithLength(100, 10);

        for (const auto [lsn, r]: {std::pair{5, range}, {7, otherRange}}) {
            dirtyMap->RegisterInflightWrite(MakeKey(lsn), r);
            dirtyMap->WriteFinished(
                MakeKey(lsn),
                r,
                MakeAnsweredHosts(MakePrimaryHosts(), MakePrimaryHosts()));
        }
        FlushAll(dirtyMap->MakeFlushHint(2), *dirtyMap);

        // A read holds lsn 7, so only lsn 5 goes under the target.
        dirtyMap->LockPBuffer(MakeKey(7));
        vchunkConfig.DisableHost(2);
        dirtyMap->UpdateConfig(vchunkConfig, true);
        EraseAll(dirtyMap->MakeEraseHint(1), *dirtyMap);
        const ui32 generation = dirtyMap->GetCurrentGeneration();
        const TPBufferKey barrier = dirtyMap->GetTargetRestoreBarrier();
        UNIT_ASSERT_VALUES_EQUAL(MakeKey(5).Print(), barrier.Print());

        // The target moves while the persist of lsn 5 is in flight.
        dirtyMap->UnlockPBuffer(MakeKey(7));
        EraseAll(dirtyMap->MakeEraseHint(1), *dirtyMap);
        UNIT_ASSERT_VALUES_EQUAL(
            MakeKey(7).Print(),
            dirtyMap->GetTargetRestoreBarrier().Print());
        UNIT_ASSERT_VALUES_EQUAL(2, dirtyMap->GetInflightCount());

        // The older persist covers lsn 5 only.
        dirtyMap->StatePersisted(generation, barrier);
        UNIT_ASSERT_VALUES_EQUAL(1, dirtyMap->GetInflightCount());

        dirtyMap->StatePersisted(
            dirtyMap->GetCurrentGeneration(),
            dirtyMap->GetTargetRestoreBarrier());
        UNIT_ASSERT_VALUES_EQUAL(0, dirtyMap->GetInflightCount());
    }

    Y_UNIT_TEST(ShouldForgetRecordCoveredByPersistedRestoreBarrier)
    {
        auto vchunkConfig = MakeTestVChunkConfig();
        auto dirtyMap = MakeDirtyMap(vchunkConfig);

        const auto range = TBlockRange16::WithLength(10, 10);
        const auto otherRange = TBlockRange16::WithLength(100, 10);

        for (const auto [lsn, r]: {std::pair{5, range}, {7, otherRange}}) {
            dirtyMap->RegisterInflightWrite(MakeKey(lsn), r);
            dirtyMap->WriteFinished(
                MakeKey(lsn),
                r,
                MakeAnsweredHosts(MakePrimaryHosts(), MakePrimaryHosts()));
        }
        FlushAll(dirtyMap->MakeFlushHint(2), *dirtyMap);

        // A read holds lsn 5, the barrier goes over it and covers lsn 7 only.
        dirtyMap->LockPBuffer(MakeKey(5));
        vchunkConfig.DisableHost(2);
        dirtyMap->UpdateConfig(vchunkConfig, true);
        EraseAll(dirtyMap->MakeEraseHint(1), *dirtyMap);
        UNIT_ASSERT_VALUES_EQUAL(
            MakeKey(7).Print(),
            dirtyMap->GetTargetRestoreBarrier().Print());
        dirtyMap->StatePersisted(
            dirtyMap->GetCurrentGeneration(),
            dirtyMap->GetTargetRestoreBarrier());
        UNIT_ASSERT_VALUES_EQUAL(1, dirtyMap->GetInflightCount());

        // lsn 5 becomes coverable under the persisted barrier and leaves.
        dirtyMap->UnlockPBuffer(MakeKey(5));
        EraseAll(dirtyMap->MakeEraseHint(1), *dirtyMap);
        UNIT_ASSERT_VALUES_EQUAL(0, dirtyMap->GetInflightCount());
        UNIT_ASSERT_VALUES_EQUAL(false, dirtyMap->NeedPersist());
    }

    Y_UNIT_TEST(ShouldRaiseRestoreBarrierUpToUnflushedRecord)
    {
        auto vchunkConfig = MakeTestVChunkConfig();
        auto dirtyMap = MakeDirtyMap(vchunkConfig);

        const auto range = TBlockRange16::WithLength(10, 10);
        const auto otherRange = TBlockRange16::WithLength(100, 10);

        for (const auto [lsn, r]: {std::pair{3, range}, {7, otherRange}}) {
            dirtyMap->RegisterInflightWrite(MakeKey(lsn), r);
            dirtyMap->WriteFinished(
                MakeKey(lsn),
                r,
                MakeAnsweredHosts(MakePrimaryHosts(), MakePrimaryHosts()));
        }
        FlushAll(dirtyMap->MakeFlushHint(2), *dirtyMap);

        // lsn 5 is pending: its data may live only in PBuffers.
        dirtyMap->RegisterInflightWrite(
            MakeKey(5),
            TBlockRange16::WithLength(200, 10));

        vchunkConfig.DisableHost(2);
        dirtyMap->UpdateConfig(vchunkConfig, true);
        EraseAll(dirtyMap->MakeEraseHint(1), *dirtyMap);

        // lsn 7 waits for lsn 5, lsn 3 goes under the target.
        UNIT_ASSERT_VALUES_EQUAL(
            MakeKey(3).Print(),
            dirtyMap->GetTargetRestoreBarrier().Print());
        dirtyMap->StatePersisted(
            dirtyMap->GetCurrentGeneration(),
            dirtyMap->GetTargetRestoreBarrier());
        UNIT_ASSERT_VALUES_EQUAL(2, dirtyMap->GetInflightCount());
    }

    Y_UNIT_TEST(ShouldHandleSafeBarrierWithPendingWrite)
    {
        const auto vchunkConfig = MakeTestVChunkConfig();
        auto dirtyMap = MakeDirtyMap(vchunkConfig);

        // No writes yet — no barrier.
        UNIT_ASSERT(!dirtyMap->GetSafeBarrierForErase().has_value());

        // Pending write holds the barrier from the moment of
        // registration.
        dirtyMap->RegisterInflightWrite(
            MakeKey(100),
            TBlockRange16::WithLength(10, 10));
        UNIT_ASSERT_VALUES_EQUAL(
            MakeKey(100).Print(),
            dirtyMap->GetSafeBarrierForErase()->Print());

        // Second pending write — barrier stays at 100.
        dirtyMap->RegisterInflightWrite(
            MakeKey(200),
            TBlockRange16::WithLength(20, 10));
        UNIT_ASSERT_VALUES_EQUAL(
            MakeKey(100).Print(),
            dirtyMap->GetSafeBarrierForErase()->Print());

        // Completing write 100 with sub-quorum drops it.
        dirtyMap->WriteFinished(
            MakeKey(100),
            TBlockRange16::WithLength(10, 10),
            MakeAnsweredHosts(
                MakePrimaryHosts(),
                MakeHostMask(true, true, false, false, false)));
        UNIT_ASSERT_VALUES_EQUAL(
            MakeKey(200).Print(),
            dirtyMap->GetSafeBarrierForErase()->Print());

        // Completing write 200 with quorum keeps it until erased.
        dirtyMap->WriteFinished(
            MakeKey(200),
            TBlockRange16::WithLength(20, 10),
            MakeAnsweredHosts(MakePrimaryHosts(), MakePrimaryHosts()));
        UNIT_ASSERT_VALUES_EQUAL(
            MakeKey(200).Print(),
            dirtyMap->GetSafeBarrierForErase()->Print());
    }

    Y_UNIT_TEST(ShouldCleanupInflightWhenHostEvacuatedDuringFlush)
    {
        auto vchunkConfig = MakeTestVChunkConfig();
        auto dirtyMap = MakeDirtyMap(vchunkConfig);

        const THostMask requested = MakePrimaryHosts();
        const THostMask confirmed = MakePrimaryHosts();

        dirtyMap->RegisterInflightWrite(
            MakeKey(123),
            TBlockRange16::WithLength(10, 10));
        dirtyMap->WriteFinished(
            MakeKey(123),
            TBlockRange16::WithLength(10, 10),
            MakeAnsweredHosts(requested, confirmed));

        UNIT_ASSERT_VALUES_EQUAL(1, dirtyMap->GetInflightCount());

        // Flush all hosts.
        auto flushHint = dirtyMap->MakeFlushHint(1);
        UNIT_ASSERT_EQUAL(false, flushHint.Empty());

        // Confirm flush on hosts 0 and 2 only (leave host 1 pending).
        dirtyMap->FlushFinished(
            THostRoute{.SourceHostIndex = 0, .DestinationHostIndex = 0},
            {MakeKey(123)},
            {});
        dirtyMap->FlushFinished(
            THostRoute{.SourceHostIndex = 2, .DestinationHostIndex = 2},
            {MakeKey(123)},
            {});

        // Host 1 bytes are still accounted.
        UNIT_ASSERT_VALUES_EQUAL(
            40960,
            dirtyMap->GetPBufferCounters(THostIndex{1}).Current.Size);

        // Evacuate host 1 — this promotes host 3 as replacement.
        // DDisk set changes from {0, 1, 2} to {0, 2, 3}, making host 1
        // "removed".
        vchunkConfig.EvacuateHost(1);
        dirtyMap->UpdateConfig(vchunkConfig, true);

        // Flush to promoted host requested.
        flushHint = dirtyMap->MakeFlushHint(1);
        UNIT_ASSERT_VALUES_EQUAL(
            "H0->H3:1:123[10..19];",
            flushHint.DebugPrint());
        dirtyMap->FlushFinished(
            THostRoute{.SourceHostIndex = 0, .DestinationHostIndex = 3},
            {MakeKey(123)},
            {});

        // Flush should have completed (FlushDesired became {0, 2} which equals
        // FlushConfirmed), erase should now be possible.
        auto eraseHints = dirtyMap->MakeEraseHint(1);
        UNIT_ASSERT_VALUES_EQUAL(false, eraseHints.Empty());

        // Erase should only cover hosts that still have write data (0 and 2).
        UNIT_ASSERT_VALUES_EQUAL("H0:1:123;H2:1:123;", eraseHints.DebugPrint());
        EraseAll(eraseHints, *dirtyMap);
        // The copy on the evacuated host 1 is left to the restore barrier.
        UNIT_ASSERT_VALUES_EQUAL(1, dirtyMap->GetInflightCount());
        UNIT_ASSERT_VALUES_EQUAL(
            MakeKey(123).Print(),
            dirtyMap->GetTargetRestoreBarrier().Print());
        dirtyMap->StatePersisted(
            dirtyMap->GetCurrentGeneration(),
            dirtyMap->GetTargetRestoreBarrier());
        UNIT_ASSERT_VALUES_EQUAL(0, dirtyMap->GetInflightCount());
    }

    Y_UNIT_TEST(ShouldCleanupInflightWhenHostEvacuatedDuringErase)
    {
        auto vchunkConfig = MakeTestVChunkConfig();
        auto dirtyMap = MakeDirtyMap(vchunkConfig);

        const THostMask requested = MakePrimaryHosts();
        const THostMask confirmed = MakePrimaryHosts();

        dirtyMap->RegisterInflightWrite(
            MakeKey(123),
            TBlockRange16::WithLength(10, 10));
        dirtyMap->WriteFinished(
            MakeKey(123),
            TBlockRange16::WithLength(10, 10),
            MakeAnsweredHosts(requested, confirmed));

        // Flush all hosts.
        auto flushHint = dirtyMap->MakeFlushHint(1);
        UNIT_ASSERT_VALUES_EQUAL(
            "H0->H0:1:123[10..19];"
            "H1->H1:1:123[10..19];"
            "H2->H2:1:123[10..19];",
            flushHint.DebugPrint());
        FlushAll(flushHint, *dirtyMap);

        // Get erase hints and finish erase on hosts 0 and 2 only.
        auto eraseHints = dirtyMap->MakeEraseHint(1);
        UNIT_ASSERT_VALUES_EQUAL(
            "H0:1:123;"
            "H1:1:123;"
            "H2:1:123;",
            eraseHints.DebugPrint());
        dirtyMap->EraseFinished(THostIndex{0}, {MakeKey(123)}, {});
        dirtyMap->EraseFinished(THostIndex{2}, {MakeKey(123)}, {});

        // Inflight item still present — host 1 erase pending.
        UNIT_ASSERT_VALUES_EQUAL(1, dirtyMap->GetInflightCount());

        // Evacuate host 1: its erase in flight may never answer, so it does
        // not hold the record. The copy is left to the restore barrier.
        vchunkConfig.EvacuateHost(1);
        dirtyMap->UpdateConfig(vchunkConfig, true);
        UNIT_ASSERT_VALUES_EQUAL(1, dirtyMap->GetInflightCount());
        UNIT_ASSERT_VALUES_EQUAL(
            MakeKey(123).Print(),
            dirtyMap->GetTargetRestoreBarrier().Print());

        dirtyMap->StatePersisted(
            dirtyMap->GetCurrentGeneration(),
            dirtyMap->GetTargetRestoreBarrier());
        UNIT_ASSERT_VALUES_EQUAL(0, dirtyMap->GetInflightCount());

        // The late erase answer from the evacuated host is ignored.
        dirtyMap->EraseFinished(THostIndex{1}, {MakeKey(123)}, {});
        UNIT_ASSERT_VALUES_EQUAL(0, dirtyMap->GetInflightCount());
    }

    Y_UNIT_TEST(ShouldReleasePBufferCountersOnHostEvacuation)
    {
        auto vchunkConfig = MakeTestVChunkConfig();
        auto dirtyMap = MakeDirtyMap(vchunkConfig);

        const THostMask requested = MakePrimaryHosts();
        const THostMask confirmed = MakePrimaryHosts();

        dirtyMap->RegisterInflightWrite(
            MakeKey(123),
            TBlockRange16::WithLength(10, 10));
        dirtyMap->WriteFinished(
            MakeKey(123),
            TBlockRange16::WithLength(10, 10),
            MakeAnsweredHosts(requested, confirmed));

        // Verify all 3 primary hosts have byte counters.
        for (THostIndex h: MakePrimaryHosts()) {
            auto counters = dirtyMap->GetPBufferCounters(h);
            UNIT_ASSERT_VALUES_EQUAL(40960, counters.Current.Size);
        }

        // Evacuate host 2 — host 3 gets promoted; DDisk set becomes {0, 1, 3}.
        vchunkConfig.EvacuateHost(2);
        dirtyMap->UpdateConfig(vchunkConfig, true);

        // Hosts counters should be unchanged.
        UNIT_ASSERT_VALUES_EQUAL(
            40960,
            dirtyMap->GetPBufferCounters(THostIndex{0}).Current.Size);
        UNIT_ASSERT_VALUES_EQUAL(
            40960,
            dirtyMap->GetPBufferCounters(THostIndex{1}).Current.Size);
        UNIT_ASSERT_VALUES_EQUAL(
            40960,
            dirtyMap->GetPBufferCounters(THostIndex{2}).Current.Size);

        // Total bytes should remain as historical record.
        UNIT_ASSERT_VALUES_EQUAL(
            40960,
            dirtyMap->GetPBufferCounters(THostIndex{2}).Total.Size);
    }

    Y_UNIT_TEST(ShouldIgnoreOutdatedFlushResponseAfterInflightRemoved)
    {
        const auto vchunkConfig = MakeTestVChunkConfig();
        auto dirtyMap = MakeDirtyMap(vchunkConfig);

        const THostMask requested = MakePrimaryHosts();
        const THostMask confirmed = MakePrimaryHosts();

        // Complete a full write -> flush -> erase lifecycle so the inflight
        // item for lsn 123 is removed from the map.
        dirtyMap->RegisterInflightWrite(
            MakeKey(123),
            TBlockRange16::WithLength(10, 10));
        dirtyMap->WriteFinished(
            MakeKey(123),
            TBlockRange16::WithLength(10, 10),
            MakeAnsweredHosts(requested, confirmed));

        auto flushHint = dirtyMap->MakeFlushHint(1);
        UNIT_ASSERT_EQUAL(false, flushHint.Empty());
        FlushAll(flushHint, *dirtyMap);

        auto eraseHints = dirtyMap->MakeEraseHint(1);
        UNIT_ASSERT_EQUAL(false, eraseHints.Empty());
        EraseAll(eraseHints, *dirtyMap);
        // The inflight item is gone.
        UNIT_ASSERT_VALUES_EQUAL(0, dirtyMap->GetInflightCount());

        // An outdated flush response for the already-removed inflight item must
        // be ignored gracefully. Previously this tripped a Y_ABORT_UNLESS(item)
        // invariant check. Exercise both the flushOk and flushFailed branches
        // on still-enabled destination hosts.
        dirtyMap->FlushFinished(
            THostRoute{.SourceHostIndex = 0, .DestinationHostIndex = 0},
            {MakeKey(123)},
            {});
        dirtyMap->FlushFinished(
            THostRoute{.SourceHostIndex = 1, .DestinationHostIndex = 1},
            {},
            {MakeKey(123)});

        // Nothing should have changed and no new flush hints appear.
        UNIT_ASSERT_VALUES_EQUAL(0, dirtyMap->GetInflightCount());
        UNIT_ASSERT_EQUAL(true, dirtyMap->MakeFlushHint(1).Empty());
    }

    // A host can be evacuated (disabled AND demoted out of the DDisk set)
    // after a write was registered (pending) but before its successful write
    // response arrives. WriteFinished must then drop all references to the
    // evacuated host: release its PBuffer byte counters and exclude it from
    // reads. Only demoted hosts (DisabledHosts \ DesiredDDisks) are dropped.
    Y_UNIT_TEST(ShouldReleaseEvacuatedHostOnWriteFinished)
    {
        auto vchunkConfig = MakeTestVChunkConfig();
        auto dirtyMap = MakeDirtyMap(vchunkConfig);

        const THostMask requested = MakePrimaryHosts();   // {0, 1, 2}
        const THostMask confirmed = MakePrimaryHosts();   // {0, 1, 2}

        // Register a pending write across all three primary hosts.
        dirtyMap->RegisterInflightWrite(
            MakeKey(123),
            TBlockRange16::WithLength(10, 10));
        UNIT_ASSERT_VALUES_EQUAL(1, dirtyMap->GetInflightCount());

        // Host 0 is evacuated after the write is registered but before the
        // write response arrives. EvacuateHost disables host 0 and demotes it
        // out of the DDisk set (promoting host 3 as replacement). The write is
        // still pending (WriteHosts.Requested is empty), so UpdateConfig's
        // RemoveHosts is a no-op and the inflight item survives.
        vchunkConfig.EvacuateHost(0);
        dirtyMap->UpdateConfig(vchunkConfig, true);
        UNIT_ASSERT_VALUES_EQUAL(1, dirtyMap->GetInflightCount());

        // The write response finally arrives, confirming all three hosts,
        // including the now-evacuated host 0.
        dirtyMap->WriteFinished(
            MakeKey(123),
            TBlockRange16::WithLength(10, 10),
            MakeAnsweredHosts(requested, confirmed));

        // Quorum is still held by the two remaining hosts, so the inflight item
        // survives.
        UNIT_ASSERT_VALUES_EQUAL(1, dirtyMap->GetInflightCount());

        // Counters should not be changed
        UNIT_ASSERT_VALUES_EQUAL(
            40960,
            dirtyMap->GetPBufferCounters(THostIndex{0}).Current.Size);
        UNIT_ASSERT_VALUES_EQUAL(
            40960,
            dirtyMap->GetPBufferCounters(THostIndex{1}).Current.Size);
        UNIT_ASSERT_VALUES_EQUAL(
            40960,
            dirtyMap->GetPBufferCounters(THostIndex{2}).Current.Size);

        // Reads only see the remaining confirmed hosts, never the evacuated
        // one.
        auto readHint =
            dirtyMap->MakeReadHint(TBlockRange16::WithLength(10, 10));
        UNIT_ASSERT_VALUES_EQUAL(
            "1:123{[H1,H2][10..19][0..9]};",
            readHint.DebugPrint());
    }

    // Contrast with evacuation: a host that is only temporarily disabled but
    // still remains a desired DDisk must NOT have its references dropped on
    // WriteFinished. The demoted set (DisabledHosts \ DesiredDDisks) is empty,
    // so its PBuffer data is preserved (the host is expected to come back).
    Y_UNIT_TEST(ShouldKeepTemporarilyDisabledDDiskOnWriteFinished)
    {
        auto vchunkConfig = MakeTestVChunkConfig();
        auto dirtyMap = MakeDirtyMap(vchunkConfig);

        const THostMask requested = MakePrimaryHosts();   // {0, 1, 2}
        const THostMask confirmed = MakePrimaryHosts();   // {0, 1, 2}

        // Register a pending write across all three primary hosts.
        dirtyMap->RegisterInflightWrite(
            MakeKey(123),
            TBlockRange16::WithLength(10, 10));
        UNIT_ASSERT_VALUES_EQUAL(1, dirtyMap->GetInflightCount());

        // Host 0 is only temporarily disabled: it stays in the DDisk set, so
        // DesiredDDisks is unchanged and UpdateConfig runs no RemoveHosts.
        vchunkConfig.DisableHost(0);
        dirtyMap->UpdateConfig(vchunkConfig, true);
        UNIT_ASSERT_VALUES_EQUAL(1, dirtyMap->GetInflightCount());

        // The write response finally arrives, confirming all three hosts,
        // including the temporarily-disabled host 0.
        dirtyMap->WriteFinished(
            MakeKey(123),
            TBlockRange16::WithLength(10, 10),
            MakeAnsweredHosts(requested, confirmed));

        UNIT_ASSERT_VALUES_EQUAL(1, dirtyMap->GetInflightCount());

        // Host 0 is still a desired DDisk, so its references are preserved: its
        // PBuffer data is kept, unlike the evacuation case.
        UNIT_ASSERT_VALUES_EQUAL(
            40960,
            dirtyMap->GetPBufferCounters(THostIndex{0}).Current.Size);
        UNIT_ASSERT_VALUES_EQUAL(
            40960,
            dirtyMap->GetPBufferCounters(THostIndex{1}).Current.Size);
        UNIT_ASSERT_VALUES_EQUAL(
            40960,
            dirtyMap->GetPBufferCounters(THostIndex{2}).Current.Size);

        // Reads still exclude the disabled host from the hint mask, but the
        // data remains on its PBuffer for when it comes back online.
        auto readHint =
            dirtyMap->MakeReadHint(TBlockRange16::WithLength(10, 10));
        UNIT_ASSERT_VALUES_EQUAL(
            "1:123{[H1,H2][10..19][0..9]};",
            readHint.DebugPrint());

        // No flush is generated while a desired DDisk is still disabled.
        UNIT_ASSERT_EQUAL(true, dirtyMap->MakeFlushHint(1).Empty());
    }

    Y_UNIT_TEST(ShouldReturnFreshRangeForFreshDDisk)
    {
        auto vchunkConfig = MakeTestVChunkConfig();

        auto dirtyMap = MakeDirtyMap(vchunkConfig);
        dirtyMap->SetReadablePrefixDebugOnly(0, 30 * DefaultBlockSize);

        const ui64 totalBlocks =
            GetVChunkBlockCount(DefaultBlockSize, DefaultVChunkSize);

        // A fully operational DDisk has no fresh range to sync.
        UNIT_ASSERT_EQUAL(std::nullopt, dirtyMap->GetFreshRange(THostIndex{1}));

        UNIT_ASSERT_VALUES_EQUAL(
            "H0*{Fresh+,30};"
            "H1*{Operational,32768};"
            "H2*{Operational,32768};"
            "H3+{Disabled,0};"
            "H4+{Disabled,0};",
            dirtyMap->DebugPrintDDiskState());

        // The fresh range starts right after the operational block count and
        // spans up to the end of the vchunk.
        auto freshRange = dirtyMap->GetFreshRange(THostIndex{0});
        UNIT_ASSERT(freshRange.has_value());
        UNIT_ASSERT_VALUES_EQUAL(
            TBlockRange16::MakeClosedInterval(30, totalBlocks - 1),
            *freshRange);

        // Operational DDisks still have no fresh range.
        UNIT_ASSERT_EQUAL(std::nullopt, dirtyMap->GetFreshRange(THostIndex{1}));
        UNIT_ASSERT_EQUAL(std::nullopt, dirtyMap->GetFreshRange(THostIndex{2}));
    }

    Y_UNIT_TEST(ShouldAdvanceFreshRangeAfterRangeSynced)
    {
        const ui64 totalBlocks =
            GetVChunkBlockCount(DefaultBlockSize, DefaultVChunkSize);

        auto vchunkConfig = MakeTestVChunkConfig();

        auto dirtyMap = MakeDirtyMap(vchunkConfig);
        dirtyMap->SetReadablePrefixDebugOnly(0, 0);

        UNIT_ASSERT_VALUES_EQUAL(
            TBlockRange16::MakeClosedInterval(0, totalBlocks - 1),
            *dirtyMap->GetFreshRange(THostIndex{0}));
        UNIT_ASSERT_VALUES_EQUAL(
            "H0*{Fresh+,0};"
            "H1*{Operational,32768};"
            "H2*{Operational,32768};"
            "H3+{Disabled,0};"
            "H4+{Disabled,0};",
            dirtyMap->DebugPrintDDiskState());

        // Sync the first 256 blocks. The operational block count should advance
        // to 256 and the fresh range should shrink accordingly.
        auto freshRange = dirtyMap->GetFreshRange(THostIndex{0});
        UNIT_ASSERT_VALUES_EQUAL(
            TBlockRange16::MakeClosedInterval(0, totalBlocks - 1),
            *freshRange);
        auto syncRange = TBlockRange16::MakeClosedInterval(0, 255);
        auto syncHint = dirtyMap->BeginRangeSync(THostIndex{0}, syncRange);
        dirtyMap->EndRangeSync(syncHint.SyncId, true);

        UNIT_ASSERT_VALUES_EQUAL(
            TBlockRange16::MakeClosedInterval(256, totalBlocks - 1),
            *dirtyMap->GetFreshRange(THostIndex{0}));
        UNIT_ASSERT_VALUES_EQUAL(
            "H0*{Fresh+,256};"
            "H1*{Operational,32768};"
            "H2*{Operational,32768};"
            "H3+{Disabled,0};"
            "H4+{Disabled,0};",
            dirtyMap->DebugPrintDDiskState());

        // Sync the remaining blocks. The DDisk becomes fully operational and no
        // longer reports a fresh range.
        syncRange = TBlockRange16::MakeClosedInterval(256, totalBlocks - 1);
        syncHint = dirtyMap->BeginRangeSync(THostIndex{0}, syncRange);
        dirtyMap->EndRangeSync(syncHint.SyncId, true);

        UNIT_ASSERT_EQUAL(std::nullopt, dirtyMap->GetFreshRange(THostIndex{0}));
        UNIT_ASSERT_VALUES_EQUAL(
            "H0*{Operational,32768};"
            "H1*{Operational,32768};"
            "H2*{Operational,32768};"
            "H3+{Disabled,0};"
            "H4+{Disabled,0};",
            dirtyMap->DebugPrintDDiskState());
    }

    Y_UNIT_TEST(ShouldTriggerRangeSyncStartWithoutInflightFlush)
    {
        auto vchunkConfig = MakeTestVChunkConfig();

        auto dirtyMap = MakeDirtyMap(vchunkConfig);
        dirtyMap->SetReadablePrefixDebugOnly(0, 0);

        const auto range = TBlockRange16::MakeClosedInterval(0, 255);

        // With no overlapping inflight flush, the sync start trigger should be
        // ready immediately.
        auto syncHint = dirtyMap->BeginRangeSync(THostIndex{0}, range);
        UNIT_ASSERT_VALUES_EQUAL(true, syncHint.ReadyToStart.HasValue());

        // The sync should be registered as in-flight and ready to run.
        UNIT_ASSERT_VALUES_EQUAL(
            "H0[0..255]ready;",
            dirtyMap->DebugPrintInflightSync());

        // Completing the sync removes it from the in-flight sync map.
        dirtyMap->EndRangeSync(syncHint.SyncId, true);
        UNIT_ASSERT_VALUES_EQUAL("", dirtyMap->DebugPrintInflightSync());
    }

    Y_UNIT_TEST(ShouldNotAdvanceFreshRangeWhenRangeSyncFailed)
    {
        const ui64 totalBlocks =
            GetVChunkBlockCount(DefaultBlockSize, DefaultVChunkSize);

        auto vchunkConfig = MakeTestVChunkConfig();

        auto dirtyMap = MakeDirtyMap(vchunkConfig);
        dirtyMap->SetReadablePrefixDebugOnly(0, 0);

        UNIT_ASSERT_VALUES_EQUAL(
            TBlockRange16::MakeClosedInterval(0, totalBlocks - 1),
            *dirtyMap->GetFreshRange(THostIndex{0}));

        const auto syncRange = TBlockRange16::MakeClosedInterval(0, 255);
        auto syncHint = dirtyMap->BeginRangeSync(THostIndex{0}, syncRange);

        // A failed sync must be removed from the in-flight sync map, but it
        // must NOT advance the operational block count / shrink the fresh
        // range.
        dirtyMap->EndRangeSync(syncHint.SyncId, false);
        UNIT_ASSERT_VALUES_EQUAL("", dirtyMap->DebugPrintInflightSync());

        UNIT_ASSERT_VALUES_EQUAL(
            TBlockRange16::MakeClosedInterval(0, totalBlocks - 1),
            *dirtyMap->GetFreshRange(THostIndex{0}));
        UNIT_ASSERT_VALUES_EQUAL(
            "H0*{Fresh+,0};"
            "H1*{Operational,32768};"
            "H2*{Operational,32768};"
            "H3+{Disabled,0};"
            "H4+{Disabled,0};",
            dirtyMap->DebugPrintDDiskState());
    }

    // Exercises the full persist lifecycle:
    //   - NeedPersist() starts false and generation is 0.
    //   - After a flush that changes a fresh DDisk's Behind field,
    //     NeedPersist() becomes true and generation advances.
    //   - GetStateForPersist() captures the generation and correct DDisk count.
    //   - StatePersisted() resets NeedPersist() to false.
    //   - Behind data blocks MakeEraseHint() until it is persisted.
    Y_UNIT_TEST(PersistLifecycleAndEraseBlockedByBehindData)
    {
        auto vchunkConfig = MakeTestVChunkConfig();

        // H3 is fresh; successful writes remove ranges from Behind.
        // H1 is lagging; writes populate Behind field.
        vchunkConfig.PromoteHost(3);
        vchunkConfig.DisableHost(1);

        auto dirtyMap = MakeDirtyMap(vchunkConfig);
        dirtyMap->SetReadablePrefixDebugOnly(3, DefaultBlockSize * 5);

        // Initially no changes.
        UNIT_ASSERT_VALUES_EQUAL(false, dirtyMap->NeedPersist());
        UNIT_ASSERT_VALUES_EQUAL(0, dirtyMap->GetCurrentGeneration());

        const THostMask requested = MakeHostMask(true, true, true, true, false);
        dirtyMap->RegisterInflightWrite(
            MakeKey(100),
            TBlockRange16::WithLength(10, 10));
        dirtyMap->WriteFinished(
            MakeKey(100),
            TBlockRange16::WithLength(10, 10),
            MakeAnsweredHosts(requested, requested));

        // Flush all DDisks; H3's Behind field changes → generation increments.
        auto flushHint = dirtyMap->MakeFlushHint(1);
        UNIT_ASSERT_EQUAL(false, flushHint.Empty());
        FlushAll(flushHint, *dirtyMap);

        // Can't erase not persisted red blocks.
        auto eraseHints = dirtyMap->MakeEraseHint(1);
        UNIT_ASSERT_VALUES_EQUAL("", eraseHints.DebugPrint());

        // GetStateForPersist saves one entry per host slot
        // (DirectBlockGroupHostCount = 5).
        UNIT_ASSERT_VALUES_EQUAL(true, dirtyMap->NeedPersist());
        const ui32 gen = dirtyMap->GetCurrentGeneration();
        UNIT_ASSERT(gen > 0);
        auto state = dirtyMap->GetStateForPersist();
        UNIT_ASSERT_VALUES_EQUAL(5, state.DDiskStatesSize());

        // StatePersisted() resets the persist flag.
        dirtyMap->StatePersisted(gen, dirtyMap->GetTargetRestoreBarrier());
        UNIT_ASSERT_VALUES_EQUAL(false, dirtyMap->NeedPersist());

        // Persisted Behind state no longer blocks erase.
        UNIT_ASSERT_VALUES_EQUAL(
            "  H1: [10..19]\n"
            "  H3: [5..9][20..32767]\n",
            dirtyMap->DebugPrintBehind());
        eraseHints = dirtyMap->MakeEraseHint(1);
        UNIT_ASSERT_VALUES_EQUAL(
            "H0:1:100;"
            "H2:1:100;"
            "H3:1:100;",
            eraseHints.DebugPrint());
    }

    // Load() restores the per-DDisk Behind state captured by
    // GetStateForPersist() into a freshly constructed dirty map.
    Y_UNIT_TEST(ShouldLoadPersistedDDiskState)
    {
        auto vchunkConfig = MakeTestVChunkConfig();

        // H3 is fresh; successful writes remove ranges from Behind.
        // H1 is lagging; writes populate Behind field.
        vchunkConfig.PromoteHost(3);
        vchunkConfig.DisableHost(1);

        auto source = MakeDirtyMap(vchunkConfig);
        source->SetReadablePrefixDebugOnly(3, DefaultBlockSize * 5);

        const THostMask requested = MakeHostMask(true, true, true, true, false);
        source->RegisterInflightWrite(
            MakeKey(100),
            TBlockRange16::WithLength(10, 10));
        source->WriteFinished(
            MakeKey(100),
            TBlockRange16::WithLength(10, 10),
            MakeAnsweredHosts(requested, requested));

        // Flush all DDisks so H3's Behind field drops the flushed range.
        auto flushHint = source->MakeFlushHint(1);
        UNIT_ASSERT_EQUAL(false, flushHint.Empty());
        FlushAll(flushHint, *source);

        UNIT_ASSERT_VALUES_EQUAL(
            "  H1: [10..19]\n"
            "  H3: [5..9][20..32767]\n",
            source->DebugPrintBehind());

        const auto persisted = source->GetStateForPersist();
        UNIT_ASSERT_VALUES_EQUAL(5, persisted.DDiskStatesSize());

        auto target = std::make_shared<TBlocksDirtyMap>(
            CreateArenaAllocatorPool(),
            vchunkConfig,
            true,
            persisted,
            DefaultBlockSize,
            GetVChunkBlockCount(DefaultBlockSize, DefaultVChunkSize));

        // After load the target mirrors the source's Behind fields.
        UNIT_ASSERT_VALUES_EQUAL(
            source->DebugPrintBehind(),
            target->DebugPrintBehind());
    }

    Y_UNIT_TEST(ShouldBuildDirtyStateForConfigPersistWithoutApplyingConfig)
    {
        const auto currentConfig = MakeTestVChunkConfig();
        auto dirtyMap = MakeDirtyMap(currentConfig);

        auto nextConfig = currentConfig;
        nextConfig.PromoteHost(3);

        const auto persisted = dirtyMap->MakeFutureState(nextConfig, true);
        UNIT_ASSERT_VALUES_EQUAL(5, persisted.DDiskStatesSize());

        auto restored = std::make_shared<TBlocksDirtyMap>(
            CreateArenaAllocatorPool(),
            nextConfig,
            true,
            persisted,
            DefaultBlockSize,
            GetVChunkBlockCount(DefaultBlockSize, DefaultVChunkSize));

        UNIT_ASSERT_VALUES_EQUAL(
            "  H3: [0..32767]\n",
            restored->DebugPrintBehind());
        UNIT_ASSERT_VALUES_EQUAL("", dirtyMap->DebugPrintBehind());
    }

    // A default-constructed proto keeps the initial DDisk state derived from
    // the VChunk config.
    Y_UNIT_TEST(ShouldConstructFromEmptyState)
    {
        const auto vchunkConfig = MakeTestVChunkConfig();
        auto dirtyMap = MakeUntouchedDirtyMap(vchunkConfig);

        const auto before = dirtyMap->DebugPrintDDiskState();

        UNIT_ASSERT_VALUES_EQUAL("", dirtyMap->DebugPrintBehind());
        UNIT_ASSERT_VALUES_EQUAL(before, dirtyMap->DebugPrintDDiskState());
    }

    Y_UNIT_TEST(ShouldMakeFlushHintsWithoutTouchedState)
    {
        const auto vchunkConfig = MakeTestVChunkConfig();
        auto dirtyMap = MakeUntouchedDirtyMap(vchunkConfig);

        UNIT_ASSERT_VALUES_EQUAL(false, dirtyMap->NeedPersist());

        const auto pBufferKey = MakeKey(123);
        const auto range = TBlockRange16::WithLength(10, 10);
        const auto requested = MakePrimaryHosts();
        dirtyMap->RegisterInflightWrite(pBufferKey, range);
        dirtyMap->WriteFinished(
            pBufferKey,
            range,
            MakeAnsweredHosts(requested, requested));

        UNIT_ASSERT_VALUES_EQUAL(false, dirtyMap->NeedPersist());
        UNIT_ASSERT_VALUES_EQUAL(false, dirtyMap->MakeFlushHint(1).Empty());
    }

    Y_UNIT_TEST(ShouldInitializeAddedDDiskFromTouchedState)
    {
        const auto initialConfig = MakeTestVChunkConfig();
        auto untouched = MakeUntouchedDirtyMap(initialConfig);
        auto touched = MakeDirtyMap(initialConfig);

        auto nextConfig = initialConfig;
        nextConfig.PromoteHost(3);
        untouched->UpdateConfig(nextConfig, false);
        touched->UpdateConfig(nextConfig, true);

        UNIT_ASSERT(!untouched->GetFreshRange(3));

        const auto freshRange = touched->GetFreshRange(3);
        UNIT_ASSERT(freshRange);
        UNIT_ASSERT_VALUES_EQUAL(0, freshRange->Start);
        UNIT_ASSERT_VALUES_EQUAL(
            GetVChunkBlockCount(DefaultBlockSize, DefaultVChunkSize),
            freshRange->End + 1);
    }

    Y_UNIT_TEST(ShouldNotEraseUntaggedLsn)
    {
        auto vchunkConfig = MakeTestVChunkConfig();

        // Promote hand-off H3 to a primary DDisk so we have 4 desired DDisks.
        vchunkConfig.PromoteHost(3);

        auto dirtyMap = MakeDirtyMap(vchunkConfig);

        // Disable H3 while it stays a desired DDisk -> it starts lagging and
        // will record ranges it misses as Behind.
        vchunkConfig.DisableHost(3);
        dirtyMap->UpdateConfig(vchunkConfig, true);

        UNIT_ASSERT_VALUES_EQUAL(false, dirtyMap->NeedPersist());
        UNIT_ASSERT_VALUES_EQUAL(0u, dirtyMap->GetCurrentGeneration());

        // Write to the three enabled DDisks (quorum) and flush. The lagging H3
        // misses the flush, so the range is recorded in its Behind field and
        // the generation advances.
        const THostMask requested =
            MakeHostMask(true, true, true, false, false);
        dirtyMap->RegisterInflightWrite(
            MakeKey(123),
            TBlockRange16::WithLength(10, 10));
        dirtyMap->WriteFinished(
            MakeKey(123),
            TBlockRange16::WithLength(10, 10),
            MakeAnsweredHosts(requested, requested));

        auto flushHint = dirtyMap->MakeFlushHint(1);
        UNIT_ASSERT_EQUAL(false, flushHint.Empty());
        FlushAll(flushHint, *dirtyMap);

        // H3 now lags behind on the written range; generation is 1.
        UNIT_ASSERT_VALUES_EQUAL(
            "  H3: [10..19]\n",
            dirtyMap->DebugPrintBehind());
        UNIT_ASSERT_VALUES_EQUAL(1u, dirtyMap->GetCurrentGeneration());
        UNIT_ASSERT_VALUES_EQUAL(true, dirtyMap->NeedPersist());

        // Can't erase since state not persisted yet.
        auto eraseHints = dirtyMap->MakeEraseHint(1);
        UNIT_ASSERT_VALUES_EQUAL("", eraseHints.DebugPrint());
        UNIT_ASSERT_VALUES_EQUAL(1, dirtyMap->GetInflightCount());

        // Persist generation 1.
        dirtyMap->StatePersisted(1, dirtyMap->GetTargetRestoreBarrier());
        UNIT_ASSERT_VALUES_EQUAL(false, dirtyMap->NeedPersist());

        // Can erase since red blocks persisted.
        eraseHints = dirtyMap->MakeEraseHint(1);
        UNIT_ASSERT_VALUES_EQUAL(
            "H0:1:123;"
            "H1:1:123;"
            "H2:1:123;",
            eraseHints.DebugPrint());
        EraseAll(eraseHints, *dirtyMap);

        UNIT_ASSERT_VALUES_EQUAL(0, dirtyMap->GetInflightCount());
    }
}

}   // namespace NYdb::NBS::NBlockStore::NStorage::NPartitionDirect
