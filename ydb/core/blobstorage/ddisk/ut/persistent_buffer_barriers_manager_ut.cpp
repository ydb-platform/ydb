#include <ydb/core/blobstorage/ddisk/persistent_buffer_barriers_manager.h>
#include <ydb/core/blobstorage/ddisk/persistent_buffer_space_allocator.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr::NDDisk {

namespace {

TPersistentBufferSpaceAllocator MakeAllocator(ui32 sectorsInChunk = 1024, ui32 chunkIdx = 0) {
    TPersistentBufferSpaceAllocator alloc(sectorsInChunk);
    alloc.AddNewChunk(chunkIdx);
    return alloc;
}

static constexpr ui32 TestBarriersLimit = 128;

TPersistentBufferBarriersManager MakeManager(ui32 barriersLimit = TestBarriersLimit) {
    TPersistentBufferBarriersManager mgr;
    mgr.Initialize(/*uniqueId=*/1, /*nodeId=*/1, /*pdiskId=*/1, /*slotId=*/1, barriersLimit);
    return mgr;
}

TPersistentBufferSectorInfo MakeSector(ui32 chunkIdx, ui32 sectorIdx) {
    TPersistentBufferSectorInfo s{};
    s.ChunkIdx = chunkIdx;
    s.SectorIdx = sectorIdx;
    return s;
}

// A barrier header as restore reads it from disk. A header written without a checksum carries
// CHECKSUMS_DISABLED; one without the flag is treated as checksum-verified.
TPersistentBufferBarriers MakeBarrierHeader(ui32 recordIdx, ui64 recordLsn, bool checksumsDisabled) {
    TPersistentBufferBarriers header{};
    header.Header.Flags = TPersistentBufferHeader::IS_BARRIER
        | (checksumsDisabled ? TPersistentBufferHeader::CHECKSUMS_DISABLED : TPersistentBufferHeader::NONE);
    header.Header.RecordLsn = recordLsn;
    header.Header.RecordIdx = recordIdx;
    return header;
}

// A zeroed erase header whose first (raw) LSN is `first`; compact deltas are written after it.
TPersistentBufferFastErases MakeCompactEraseHeader(ui64 first) {
    TPersistentBufferFastErases header;
    memset(&header, 0, sizeof(header));
    memcpy(header.CompactLsns, &first, sizeof(first));
    return header;
}

// Erase headers of tablet 100 in either list encoding. `intact` (RecordLsn 1) lists LSNs 100 and 105.
// `damaged` (RecordLsn 2) is the header of the list 100, 105, 106, 107 with the entry after 105 damaged
// to zero: it reads as the list 100, 105 followed by nonzero bytes after the terminator.
std::pair<TPersistentBufferFastErases, TPersistentBufferFastErases> MakeTruncatedEraseHeaders(bool isCompact,
    bool checksumsDisabled)
{
    TPersistentBufferFastErases intact;
    memset(&intact, 0, sizeof(intact));
    intact.Header.Flags = TPersistentBufferHeader::IS_ERASE
        | (isCompact ? TPersistentBufferHeader::IS_ERASE_COMPACT : TPersistentBufferHeader::NONE)
        | (checksumsDisabled ? TPersistentBufferHeader::CHECKSUMS_DISABLED : TPersistentBufferHeader::NONE);
    intact.Header.RecordLsn = 1;
    intact.TabletId = 100;
    intact.Generation = 1;
    auto damaged = intact;
    damaged.Header.RecordLsn = 2;
    if (isCompact) {
        const ui64 first = 100;
        memcpy(intact.CompactLsns, &first, sizeof(first));
        intact.CompactLsns[sizeof(ui64)] = 0x05;
        memcpy(damaged.CompactLsns, &first, sizeof(first));
        // Deltas 5, 1, 1 with the middle one damaged to a terminator.
        damaged.CompactLsns[sizeof(ui64)] = 0x05;
        damaged.CompactLsns[sizeof(ui64) + 1] = 0x00;
        damaged.CompactLsns[sizeof(ui64) + 2] = 0x01;
    } else {
        const ui64 intactLsns[] = {100, 105};
        for (size_t i = 0; i < std::size(intactLsns); ++i) {
            memcpy(intact.CompactLsns + i * sizeof(ui64), &intactLsns[i], sizeof(ui64));
        }
        // The third LSN, 106, is damaged to zero.
        const ui64 damagedLsns[] = {100, 105, 0, 107};
        for (size_t i = 0; i < std::size(damagedLsns); ++i) {
            memcpy(damaged.CompactLsns + i * sizeof(ui64), &damagedLsns[i], sizeof(ui64));
        }
    }
    return {intact, damaged};
}

static constexpr ui32 MaxRawLsns = TPersistentBufferFastErases::ErasesBufferSize / sizeof(ui64);

} // namespace

Y_UNIT_TEST_SUITE(TPersistentBufferBarriersManagerTest) {

    Y_UNIT_TEST(RestoreKeepsFastEraseVersionWithoutRecords) {
        auto mgr = MakeManager();
        auto alloc = MakeAllocator();
        TPersistentBufferFastErases oldHeader{};
        oldHeader.Header.Flags = TPersistentBufferHeader::IS_ERASE;
        oldHeader.Header.RecordLsn = 100;
        oldHeader.TabletId = 100;
        oldHeader.Generation = 1;
        const ui64 oldLsns[] = {1, 2};
        memcpy(oldHeader.CompactLsns, oldLsns, sizeof(oldLsns));
        UNIT_ASSERT(mgr.AddErase(&oldHeader.Header, 0, 10));
        std::map<TPersistentBufferId, TPersistentBuffer> buffers;
        mgr.RestoreErases(buffers, alloc);
        UNIT_ASSERT_VALUES_EQUAL(alloc.GetFreeSpace(), 1023);

        std::vector<ui64> newLsns = {564, 565};
        auto update = mgr.Erase(100, 1, newLsns, alloc);
        UNIT_ASSERT(update);
        UNIT_ASSERT_VALUES_EQUAL(update->Header.Header.RecordLsn, 101);
        UNIT_ASSERT_VALUES_EQUAL(update->OldChunkIdx, 0);
        UNIT_ASSERT_VALUES_EQUAL(update->OldSectorIdx, 10);

        // Freed sectors retain valid old headers until overwritten. Recovery must
        // choose the newer erase even when it encounters the stale header last.
        auto recovered = MakeManager();
        auto recoveredAlloc = MakeAllocator();
        UNIT_ASSERT(recovered.AddErase(&update->Header.Header, update->ChunkIdx, update->SectorIdx));
        UNIT_ASSERT(!recovered.AddErase(&oldHeader.Header, 0, 10));
        buffers[{100, 1}].Records[564] = {};
        buffers[{100, 1}].Records[565] = {};
        recovered.RestoreErases(buffers, recoveredAlloc);
        UNIT_ASSERT(buffers.empty());
    }

    Y_UNIT_TEST(RestoreKeepsBarriersWithoutRecords) {
        auto mgr = MakeManager();
        auto alloc = MakeAllocator();
        TPersistentBufferBarriers header{};
        header.Header.Flags = TPersistentBufferHeader::IS_BARRIER;
        header.Header.RecordLsn = 1;
        header.Barriers[0] = {100, 0, 0, 1};
        header.Barriers[1] = {100, 3, 42, 2};
        header.Barriers[2] = {100, Max<ui32>(), Max<ui64>(), 3};
        UNIT_ASSERT(mgr.AddBarrier(&header.Header, 0, 1));
        std::map<TPersistentBufferId, TPersistentBuffer> buffers;
        mgr.RestoreBarriers(buffers, alloc);

        UNIT_ASSERT_VALUES_EQUAL(mgr.PersistentBufferBarriersLocation.size(), 3);
        UNIT_ASSERT(mgr.PersistentBufferBarriersLocation.contains({100, 1}));
        UNIT_ASSERT_VALUES_EQUAL(mgr.GetBarrier(100, 2).Generation, 3);
        UNIT_ASSERT_VALUES_EQUAL(mgr.GetBarrier(100, 2).Lsn, 42);
        UNIT_ASSERT_VALUES_EQUAL(mgr.GetBarrier(100, 3).Generation, Max<ui32>());
        UNIT_ASSERT_VALUES_EQUAL(mgr.GetBarrier(100, 3).Lsn, Max<ui64>());
        UNIT_ASSERT(mgr.PersistentBufferBarrierHoles.empty());

        // Allocating another namespace must not overwrite a recovered empty namespace.
        mgr.MoveBarrier(200, 1, 1, MakeSector(0, 2));
        UNIT_ASSERT_VALUES_EQUAL(mgr.PersistentBufferBarriersLocation.size(), 4);
        UNIT_ASSERT_VALUES_EQUAL(mgr.GetBarrier(100, 2).Lsn, 42);
        UNIT_ASSERT_VALUES_EQUAL(mgr.GetBarrier(100, 3).Lsn, Max<ui64>());
    }

    Y_UNIT_TEST(RestoreKeepsBarrierAcrossRestartsAfterLastRecordErased) {
        TPersistentBufferBarriers header{};
        header.Header.Flags = TPersistentBufferHeader::IS_BARRIER;
        header.Header.RecordLsn = 1;
        header.Barriers[0] = {100, 2, 10, 0};
        std::map<TPersistentBufferId, TPersistentBuffer> buffers;
        buffers[{100, 2}].Records[5] = {};

        for (ui32 restart = 0; restart != 2; ++restart) {
            auto mgr = MakeManager();
            auto alloc = MakeAllocator();
            UNIT_ASSERT(mgr.AddBarrier(&header.Header, 0, 1));
            mgr.RestoreBarriers(buffers, alloc);
            UNIT_ASSERT(buffers.empty());
            UNIT_ASSERT_VALUES_EQUAL(mgr.GetBarrier(100).Generation, 2);
            UNIT_ASSERT_VALUES_EQUAL(mgr.GetBarrier(100).Lsn, 10);
            UNIT_ASSERT(mgr.PersistentBufferBarrierHoles.empty());
        }
    }

    Y_UNIT_TEST(RestoreKeepsOwnershipMarkersWithoutRecords) {
        auto mgr = MakeManager();
        auto alloc = MakeAllocator();
        TPersistentBufferBarriers header{};
        header.Header.Flags = TPersistentBufferHeader::IS_BARRIER;
        header.Header.RecordLsn = 1;
        header.Barriers[0] = {100, 0, 0, 1};
        // A deleted slot must not hide subsequent ownership markers.
        header.Barriers[2] = {100, Max<ui32>(), Max<ui64>(), 2};
        UNIT_ASSERT(mgr.AddBarrier(&header.Header, 0, 1));
        std::map<TPersistentBufferId, TPersistentBuffer> buffers;
        mgr.RestoreBarriers(buffers, alloc);
        UNIT_ASSERT(mgr.PersistentBufferBarriersLocation.contains({100, 1}));
        UNIT_ASSERT(mgr.PersistentBufferBarriersLocation.contains({100, 2}));
        UNIT_ASSERT_VALUES_EQUAL(mgr.GetBarrier(100, 2).Generation, Max<ui32>());
        UNIT_ASSERT_VALUES_EQUAL(mgr.GetBarrier(100, 2).Lsn, Max<ui64>());
        mgr.MoveBarrier(200, 0, 0, MakeSector(0, 2));
        UNIT_ASSERT(mgr.PersistentBufferBarriersLocation.contains({100, 1}));
        UNIT_ASSERT_VALUES_EQUAL(mgr.GetBarrier(100, 2).Lsn, Max<ui64>());
    }

    Y_UNIT_TEST(RestoreBarrierDoesNotEraseNewerGeneration) {
        auto mgr = MakeManager();
        auto alloc = MakeAllocator();
        TPersistentBufferBarriers header{};
        header.Header.Flags = TPersistentBufferHeader::IS_BARRIER;
        header.Header.RecordLsn = 1;
        header.Barriers[0] = {100, 1, 100, 0};
        UNIT_ASSERT(mgr.AddBarrier(&header.Header, 0, 1));
        std::map<TPersistentBufferId, TPersistentBuffer> buffers;
        buffers[{100, 2}].Records[1] = {};
        mgr.RestoreBarriers(buffers, alloc);
        UNIT_ASSERT(buffers.contains({100, 2}));
        UNIT_ASSERT(buffers.at({100, 2}).Records.contains(1));
    }

    Y_UNIT_TEST(RemovedBarrierDoesNotReappearAndKeepsFollowingEntries) {
        auto mgr = MakeManager();
        mgr.MoveBarrier(100, Max<ui32>(), Max<ui64>(), MakeSector(0, 1), 1);
        auto [unusedChunk, unusedSector, before] =
            mgr.MoveBarrier(100, 0, 0, MakeSector(0, 2), 2);
        const auto oldHeader = before.Header;
        auto [oldChunk, oldSector, after] = mgr.RemoveBarrier(100, MakeSector(0, 3), 1);
        UNIT_ASSERT_VALUES_EQUAL(oldChunk, 0);
        UNIT_ASSERT_VALUES_EQUAL(oldSector, 2);
        UNIT_ASSERT(!mgr.HasBarrier(100, 1));
        UNIT_ASSERT(mgr.HasBarrier(100, 2));
        for (bool reverse : {false, true}) {
            auto restored = MakeManager();
            auto alloc = MakeAllocator();
            // Recovery can discover both physical copies in either order.
            if (reverse) {
                restored.AddBarrier(&after.Header.Header, 0, 3);
                restored.AddBarrier(&oldHeader.Header, 0, 2);
            } else {
                restored.AddBarrier(&oldHeader.Header, 0, 2);
                restored.AddBarrier(&after.Header.Header, 0, 3);
            }
            std::map<TPersistentBufferId, TPersistentBuffer> buffers;
            restored.RestoreBarriers(buffers, alloc);
            UNIT_ASSERT(!restored.HasBarrier(100, 1));
            UNIT_ASSERT(restored.HasBarrier(100, 2));
        }
    }

    Y_UNIT_TEST(CompactDoesNotSetFlagWhenFitsRaw) {
        auto mgr = MakeManager();

        // Use exactly MaxRawLsns LSNs split across old and new – fits raw.
        std::vector<ui64> oldLsns;
        std::vector<ui64> newLsns;
        for (ui64 i = 1; i <= 200; i++) oldLsns.push_back(i * 10);
        for (ui64 i = 201; i <= MaxRawLsns; i++) newLsns.push_back(i * 10);

        TPersistentBufferFastErases header{};
        bool ok = mgr.Compact(oldLsns, newLsns, header);
        UNIT_ASSERT(ok);

        // IS_ERASE_COMPACT must NOT be set.
        UNIT_ASSERT_C(
            !(header.Header.Flags & TPersistentBufferHeader::IS_ERASE_COMPACT),
            "IS_ERASE_COMPACT must not be set when data fits in raw storage");

        auto recovered = mgr.Uncompact(header.CompactLsns, false).value();
        UNIT_ASSERT_VALUES_EQUAL(recovered.size(), MaxRawLsns);
        for (ui64 i = 1; i <= MaxRawLsns; i++) {
            UNIT_ASSERT_VALUES_EQUAL(recovered[i - 1], i * 10);
        }
    }

    Y_UNIT_TEST(CompactZerosUnusedTailSoUncompactStops) {
        auto mgr = MakeManager();

        // Fill CompactLsns with 0xFF so a missing terminator would be decoded as extra LSNs
        // (and is the same class of bug MSAN reports as use-of-uninitialized-value on restore).
        TPersistentBufferFastErases header;
        memset(&header, 0xFF, sizeof(header));
        header.Header.Flags = 0;

        std::vector<ui64> oldLsns = {10, 20};
        std::vector<ui64> newLsns = {30};
        UNIT_ASSERT(mgr.Compact(oldLsns, newLsns, header));
        UNIT_ASSERT(!(header.Header.Flags & TPersistentBufferHeader::IS_ERASE_COMPACT));

        auto recovered = mgr.Uncompact(header.CompactLsns, false).value();
        std::vector<ui64> expected = {10ULL, 20ULL, 30ULL};
        UNIT_ASSERT_VALUES_EQUAL(recovered, expected);
    }

    Y_UNIT_TEST(CompactLeb128ZerosUnusedTailSoUncompactStops) {
        auto mgr = MakeManager();

        TPersistentBufferFastErases header;
        memset(&header, 0xFF, sizeof(header));
        header.Header.Flags = 0;

        std::vector<ui64> oldLsns;
        std::vector<ui64> newLsns;
        for (ui64 i = 1; i <= 300; i++) oldLsns.push_back(i);
        for (ui64 i = 301; i <= MaxRawLsns + 1; i++) newLsns.push_back(i);

        UNIT_ASSERT(mgr.Compact(oldLsns, newLsns, header));
        UNIT_ASSERT(header.Header.Flags & TPersistentBufferHeader::IS_ERASE_COMPACT);

        auto recovered = mgr.Uncompact(header.CompactLsns, true).value();
        UNIT_ASSERT_VALUES_EQUAL(recovered.size(), MaxRawLsns + 1);
        for (ui64 i = 1; i <= MaxRawLsns + 1; i++) {
            UNIT_ASSERT_VALUES_EQUAL(recovered[i - 1], i);
        }
    }

    Y_UNIT_TEST(CompactSetsFlagWhenExceedsRaw) {
        auto mgr = MakeManager();

        // Use MaxRawLsns + 1 LSNs total – forces LEB128 delta encoding.
        std::vector<ui64> oldLsns;
        std::vector<ui64> newLsns;
        for (ui64 i = 1; i <= 300; i++) oldLsns.push_back(i);
        for (ui64 i = 301; i <= MaxRawLsns + 1; i++) newLsns.push_back(i);

        TPersistentBufferFastErases header{};
        bool ok = mgr.Compact(oldLsns, newLsns, header);
        UNIT_ASSERT(ok);

        // IS_ERASE_COMPACT must be set.
        UNIT_ASSERT_C(
            header.Header.Flags & TPersistentBufferHeader::IS_ERASE_COMPACT,
            "IS_ERASE_COMPACT must be set when data requires delta encoding");
    }

    Y_UNIT_TEST(CompactUncompactRoundTripWithFlag) {
        auto mgr = MakeManager();

        // Build a set large enough to require LEB128 encoding.
        std::vector<ui64> oldLsns;
        std::vector<ui64> newLsns;
        for (ui64 i = 1; i <= 300; i++) oldLsns.push_back(i);
        for (ui64 i = 301; i <= MaxRawLsns + 1; i++) newLsns.push_back(i);

        TPersistentBufferFastErases header{};
        bool ok = mgr.Compact(oldLsns, newLsns, header);
        UNIT_ASSERT(ok);
        UNIT_ASSERT(header.Header.Flags & TPersistentBufferHeader::IS_ERASE_COMPACT);

        bool isCompact = (header.Header.Flags & TPersistentBufferHeader::IS_ERASE_COMPACT) != 0;
        auto recovered = mgr.Uncompact(header.CompactLsns, isCompact).value();

        const ui64 expectedCount = MaxRawLsns + 1;
        UNIT_ASSERT_VALUES_EQUAL(recovered.size(), expectedCount);
        for (ui64 i = 1; i <= expectedCount; i++) {
            UNIT_ASSERT_C(recovered[i - 1] == i, "LSN " << i << " missing after Uncompact");
        }
    }

    Y_UNIT_TEST(CompactUncompactRoundTripNoFlag) {
        auto mgr = MakeManager();

        // Use a small set that fits in raw storage (no delta encoding).
        std::vector<ui64> oldLsns = {5, 15};
        std::vector<ui64> newLsns = {25, 35};

        TPersistentBufferFastErases header{};
        bool ok = mgr.Compact(oldLsns, newLsns, header);
        UNIT_ASSERT(ok);
        UNIT_ASSERT(!(header.Header.Flags & TPersistentBufferHeader::IS_ERASE_COMPACT));

        bool isCompact = (header.Header.Flags & TPersistentBufferHeader::IS_ERASE_COMPACT) != 0;
        auto recovered = mgr.Uncompact(header.CompactLsns, isCompact).value();
        std::vector<ui64> expected = {5ULL, 15ULL, 25ULL, 35ULL};
        UNIT_ASSERT_VALUES_EQUAL(recovered, expected);

    }

    Y_UNIT_TEST(EraseBasicSucceeds) {
        auto mgr = MakeManager();
        auto alloc = MakeAllocator();

        const ui64 tabletId = 100;
        std::vector<ui64> lsns = {10, 20};

        auto result = mgr.Erase(tabletId, 1, lsns, alloc);
        UNIT_ASSERT(result.has_value());

        // IS_ERASE must be set.
        UNIT_ASSERT(result->Header.Header.Flags & TPersistentBufferHeader::IS_ERASE);

        // The erase record must contain both LSNs.
        UNIT_ASSERT_VALUES_EQUAL(mgr.GetErasesCount(tabletId), 2u);
    }

    Y_UNIT_TEST(EraseAddEraseRoundTripWithCompactData) {
        auto mgr = MakeManager();
        // Need enough free space for multiple Erase calls.
        auto alloc = MakeAllocator(32768, 0);

        const ui64 tabletId = 200;

        // First batch: 240 LSNs (fits raw).
        std::vector<ui64> firstBatch;
        for (ui64 i = 1; i <= 240; i++) firstBatch.push_back(i);
        auto r1 = mgr.Erase(tabletId, 1, firstBatch, alloc);
        UNIT_ASSERT(r1.has_value());
        UNIT_ASSERT_VALUES_EQUAL(mgr.GetErasesCount(tabletId), 240u);

        std::vector<ui64> secondBatch;
        for (ui64 i = 241; i <= 540; i++) secondBatch.push_back(i);
        auto r2 = mgr.Erase(tabletId, 1, secondBatch, alloc);
        UNIT_ASSERT(r2.has_value());
        UNIT_ASSERT(r2->Header.Header.Flags & TPersistentBufferHeader::IS_ERASE);

        UNIT_ASSERT_VALUES_EQUAL(mgr.GetErasesCount(tabletId), 540u);

        TPersistentBufferBarriersManager mgr2;
        mgr2.Initialize(1, 1, 1, 1, TestBarriersLimit);

        // Build a header that correctly reflects what Compact() produced.
        std::vector<ui64> allLsns;
        for (ui64 i = 1; i <= 540; i++) allLsns.push_back(i);
        std::vector<ui64> emptyOld;
        TPersistentBufferFastErases compactHeader{};
        bool ok = mgr2.Compact(emptyOld, allLsns, compactHeader);
        UNIT_ASSERT(ok);
        UNIT_ASSERT(compactHeader.Header.Flags & TPersistentBufferHeader::IS_ERASE_COMPACT);

        compactHeader.Header.Flags |= TPersistentBufferHeader::IS_ERASE;
        compactHeader.Header.RecordLsn = 1;
        compactHeader.TabletId = tabletId;

        bool added = mgr2.AddErase((TPersistentBufferHeader*)&compactHeader, 0, 0);
        UNIT_ASSERT(added);
        UNIT_ASSERT_VALUES_EQUAL(mgr2.GetErasesCount(tabletId), 540u);
    }

    Y_UNIT_TEST(AddEraseCompact) {
        auto mgr = MakeManager();

        // Build a compact header via Compact().
        std::vector<ui64> oldLsns;
        std::vector<ui64> newLsns;
        for (ui64 i = 1; i <= 300; i++) oldLsns.push_back(i);
        for (ui64 i = 301; i <= MaxRawLsns + 1; i++) newLsns.push_back(i);

        TPersistentBufferFastErases header{};
        memset(&header, 0, sizeof(header));
        bool ok = mgr.Compact(oldLsns, newLsns, header);
        UNIT_ASSERT(ok);
        UNIT_ASSERT(header.Header.Flags & TPersistentBufferHeader::IS_ERASE_COMPACT);

        header.Header.Flags |= TPersistentBufferHeader::IS_ERASE;
        header.Header.RecordLsn = 1;
        header.TabletId = 2000;

        bool added = mgr.AddErase((TPersistentBufferHeader*)&header, /*chunkIdx=*/0, /*sectorIdx=*/0);
        UNIT_ASSERT(added);
        UNIT_ASSERT_VALUES_EQUAL(mgr.GetErasesCount(2000), MaxRawLsns + 1);
    }

    Y_UNIT_TEST(AddEraseNonCompact) {
        auto mgr = MakeManager();

        TPersistentBufferFastErases header{};
        memset(&header, 0, sizeof(header));
        header.Header.Flags = TPersistentBufferHeader::IS_ERASE;
        header.Header.RecordLsn = 1;
        header.TabletId = 1000;

        ui64 lsn1 = 111, lsn2 = 222;
        memcpy(header.CompactLsns, &lsn1, 8);
        memcpy(header.CompactLsns + 8, &lsn2, 8);

        bool added = mgr.AddErase((TPersistentBufferHeader*)&header, /*chunkIdx=*/0, /*sectorIdx=*/0);
        UNIT_ASSERT(added);
        UNIT_ASSERT_VALUES_EQUAL(mgr.GetErasesCount(1000), 2u);
    }

    Y_UNIT_TEST(MoveBarrierCleansEraseLsns) {
        auto mgr = MakeManager();
        auto alloc = MakeAllocator(1024, 0);

        const ui64 tabletId = 300;

        // Register some erased LSNs: 10, 20, 30, 40, 50.
        std::vector<ui64> erasedLsns = {10, 20, 30, 40, 50};
        auto eraseResult = mgr.Erase(tabletId, 1, erasedLsns, alloc);
        UNIT_ASSERT(eraseResult.has_value());
        UNIT_ASSERT_VALUES_EQUAL(mgr.GetErasesCount(tabletId), 5u);

        // Move barrier to LSN=30: LSNs <= 30 (i.e. 10, 20, 30) must be removed.
        TPersistentBufferSectorInfo sector = MakeSector(0, 5);
        mgr.MoveBarrier(tabletId, 1, /*lsn=*/30, sector);

        // Only LSNs 40 and 50 should remain.
        UNIT_ASSERT_VALUES_EQUAL(mgr.GetErasesCount(tabletId), 2u);
    }

    Y_UNIT_TEST(MoveBarrierClearsAllEraseLsns) {
        auto mgr = MakeManager();
        auto alloc = MakeAllocator(1024, 0);

        const ui64 tabletId = 400;

        std::vector<ui64> erasedLsns = {5, 15, 25};
        auto eraseResult = mgr.Erase(tabletId, 1, erasedLsns, alloc);
        UNIT_ASSERT(eraseResult.has_value());
        UNIT_ASSERT_VALUES_EQUAL(mgr.GetErasesCount(tabletId), 3u);

        // Advance barrier past all erased LSNs.
        TPersistentBufferSectorInfo sector = MakeSector(0, 10);
        mgr.MoveBarrier(tabletId, 1, /*lsn=*/100, sector);

        UNIT_ASSERT_VALUES_EQUAL(mgr.GetErasesCount(tabletId), 0u);
    }

    Y_UNIT_TEST(MoveBarrierKeepsLsnsAboveBarrier) {
        auto mgr = MakeManager();
        auto alloc = MakeAllocator(1024, 0);

        const ui64 tabletId = 500;

        std::vector<ui64> erasedLsns = {10, 20, 30, 40, 50};
        auto eraseResult = mgr.Erase(tabletId, 1, erasedLsns, alloc);
        UNIT_ASSERT(eraseResult.has_value());

        // Barrier at LSN=15: only LSN 10 should be removed; 20,30,40,50 remain.
        TPersistentBufferSectorInfo sector = MakeSector(0, 7);
        mgr.MoveBarrier(tabletId, 1, /*lsn=*/15, sector);

        UNIT_ASSERT_VALUES_EQUAL(mgr.GetErasesCount(tabletId), 4u);
    }

    Y_UNIT_TEST(MoveBarrierNoEraseRecord) {
        auto mgr = MakeManager();

        const ui64 tabletId = 600;

        // No Erase() called for this tablet – MoveBarrier must not crash.
        TPersistentBufferSectorInfo sector = MakeSector(0, 1);
        mgr.MoveBarrier(tabletId, 1, /*lsn=*/50, sector);

        // Barrier should be registered.
        UNIT_ASSERT_VALUES_EQUAL(mgr.GetBarrier(tabletId).Lsn, 50u);
    }

    Y_UNIT_TEST(MoveBarrierProgressivelyCleansEraseLsns) {
        auto mgr = MakeManager();
        auto alloc = MakeAllocator(1024, 0);

        const ui64 tabletId = 700;

        std::vector<ui64> erasedLsns = {10, 20, 30, 40, 50, 60, 70, 80};
        auto eraseResult = mgr.Erase(tabletId, 1, erasedLsns, alloc);
        UNIT_ASSERT(eraseResult.has_value());
        UNIT_ASSERT_VALUES_EQUAL(mgr.GetErasesCount(tabletId), 8u);

        TPersistentBufferSectorInfo sector1 = MakeSector(0, 2);
        mgr.MoveBarrier(tabletId, 1, /*lsn=*/25, sector1);
        // LSNs 10, 20 removed; 30,40,50,60,70,80 remain.
        UNIT_ASSERT_VALUES_EQUAL(mgr.GetErasesCount(tabletId), 6u);

        TPersistentBufferSectorInfo sector2 = MakeSector(0, 3);
        mgr.MoveBarrier(tabletId, 1, /*lsn=*/55, sector2);
        // LSNs 30,40,50 removed; 60,70,80 remain.
        UNIT_ASSERT_VALUES_EQUAL(mgr.GetErasesCount(tabletId), 3u);

        TPersistentBufferSectorInfo sector3 = MakeSector(0, 4);
        mgr.MoveBarrier(tabletId, 1, /*lsn=*/80, sector3);
        // All remaining LSNs removed.
        UNIT_ASSERT_VALUES_EQUAL(mgr.GetErasesCount(tabletId), 0u);
    }

    Y_UNIT_TEST(EraseReturnsNulloptWhenNoFreeSpace) {
        auto mgr = MakeManager();
        // Allocator with only 1 sector – Erase requires >= 2 free sectors.
        TPersistentBufferSpaceAllocator alloc(1);
        alloc.AddNewChunk(0);

        const ui64 tabletId = 800;
        std::vector<ui64> lsns = {1, 2};

        auto result = mgr.Erase(tabletId, 1, lsns, alloc);
        UNIT_ASSERT(!result.has_value());
    }

    Y_UNIT_TEST(EraseReturnsNulloptWhenTooFewLsns) {
        auto mgr = MakeManager();
        auto alloc = MakeAllocator(1024, 0);

        const ui64 tabletId = 900;
        std::vector<ui64> lsns = {42};  // only 1 LSN

        auto result = mgr.Erase(tabletId, 1, lsns, alloc);
        UNIT_ASSERT(!result.has_value());
    }

    Y_UNIT_TEST(RestoreErasesFiltersLsnsBehindBarrier) {
        auto mgr = MakeManager();
        auto alloc = MakeAllocator(1024, 0);

        const ui64 tabletId = 1001;

        // Set up a barrier at LSN=30 for the tablet via AddBarrier + RestoreBarriers.
        {
            TPersistentBufferBarriers bh{};
            memset(&bh, 0, sizeof(bh));
            memcpy(bh.Header.Signature, TPersistentBufferHeader::PersistentBufferHeaderSignature, 16);
            bh.Header.Flags = TPersistentBufferHeader::IS_BARRIER;
            bh.Header.RecordLsn = 1;
            bh.Header.PersistentBufferUniqueId = 1;
            bh.Header.NodeId = 1; bh.Header.PDiskId = 1; bh.Header.SlotId = 1;
            bh.Header.RecordIdx = 0;
            bh.Barriers[0] = {tabletId, /*Generation=*/1, /*Lsn=*/30};
            mgr.AddBarrier((TPersistentBufferHeader*)&bh, /*chunkIdx=*/0, /*sectorIdx=*/1);

            // RestoreBarriers needs records > barrier to keep the tablet alive.
            std::map<TPersistentBufferId, TPersistentBuffer> pbsForBarrier;
            TPersistentBuffer buf;
            buf.Records[40] = {};
            buf.Records[50] = {};
            pbsForBarrier[{tabletId, 0}] = std::move(buf);
            mgr.RestoreBarriers(pbsForBarrier, alloc);
        }
        UNIT_ASSERT_VALUES_EQUAL(mgr.GetBarrier(tabletId).Lsn, 30u);

        // Set up an erase record with LSNs: 10, 20, 30, 40, 50.
        {
            TPersistentBufferFastErases eh{};
            memset(&eh, 0, sizeof(eh));
            eh.Header.Flags = TPersistentBufferHeader::IS_ERASE;
            eh.Header.RecordLsn = 1;
            eh.Header.PersistentBufferUniqueId = 1;
            eh.Header.NodeId = 1; eh.Header.PDiskId = 1; eh.Header.SlotId = 1;
            eh.TabletId = tabletId;
            ui64 lsns[] = {10, 20, 30, 40, 50};
            for (int i = 0; i < 5; i++) {
                memcpy(eh.CompactLsns + i * 8, &lsns[i], 8);
            }
            mgr.AddErase((TPersistentBufferHeader*)&eh, /*chunkIdx=*/0, /*sectorIdx=*/2);
        }
        UNIT_ASSERT_VALUES_EQUAL(mgr.GetErasesCount(tabletId), 5u);

        // persistentBuffers only has records > barrier (records <= 30 already
        // removed by RestoreBarriers in real usage).
        std::map<TPersistentBufferId, TPersistentBuffer> pbs;
        {
            TPersistentBuffer buf;
            buf.Records[40] = {};
            buf.Records[50] = {};
            pbs[{tabletId, 0}] = std::move(buf);
        }

        mgr.RestoreErases(pbs, alloc);

        // LSNs 10, 20, 30 were filtered out (≤ barrier=30) from erase.Lsns,
        // so they are NOT applied. LSNs 40 and 50 were applied as erases.
        // After erasing 40 and 50, the buffer is empty → tablet removed.
        UNIT_ASSERT_C(pbs.find({tabletId, 0}) == pbs.end(),
            "Tablet must be removed: records 40 and 50 were erased by RestoreErases");
    }

    Y_UNIT_TEST(RestoreErasesBarrierCoversAllEraseLsns) {
        auto mgr = MakeManager();
        auto alloc = MakeAllocator(1024, 0);

        const ui64 tabletId = 1002;

        // Barrier at LSN=100 covers all erase LSNs {10, 20, 30}.
        {
            TPersistentBufferBarriers bh{};
            memset(&bh, 0, sizeof(bh));
            memcpy(bh.Header.Signature, TPersistentBufferHeader::PersistentBufferHeaderSignature, 16);
            bh.Header.Flags = TPersistentBufferHeader::IS_BARRIER;
            bh.Header.RecordLsn = 1;
            bh.Header.PersistentBufferUniqueId = 1;
            bh.Header.NodeId = 1; bh.Header.PDiskId = 1; bh.Header.SlotId = 1;
            bh.Header.RecordIdx = 0;
            bh.Barriers[0] = {tabletId, /*Generation=*/1, /*Lsn=*/100};
            mgr.AddBarrier((TPersistentBufferHeader*)&bh, /*chunkIdx=*/0, /*sectorIdx=*/1);

            std::map<TPersistentBufferId, TPersistentBuffer> pbsForBarrier;
            TPersistentBuffer buf;
            buf.Records[200] = {};
            pbsForBarrier[{tabletId, 0}] = std::move(buf);
            mgr.RestoreBarriers(pbsForBarrier, alloc);
        }
        UNIT_ASSERT_VALUES_EQUAL(mgr.GetBarrier(tabletId).Lsn, 100u);

        // Erase LSNs all ≤ barrier=100.
        {
            TPersistentBufferFastErases eh{};
            memset(&eh, 0, sizeof(eh));
            eh.Header.Flags = TPersistentBufferHeader::IS_ERASE;
            eh.Header.RecordLsn = 1;
            eh.Header.PersistentBufferUniqueId = 1;
            eh.Header.NodeId = 1; eh.Header.PDiskId = 1; eh.Header.SlotId = 1;
            eh.TabletId = tabletId;
            ui64 lsns[] = {10, 20, 30};
            for (int i = 0; i < 3; i++) {
                memcpy(eh.CompactLsns + i * 8, &lsns[i], 8);
            }
            mgr.AddErase((TPersistentBufferHeader*)&eh, /*chunkIdx=*/0, /*sectorIdx=*/2);
        }

        // persistentBuffers has only record at LSN=200 (above barrier).
        std::map<TPersistentBufferId, TPersistentBuffer> pbs;
        {
            TPersistentBuffer buf;
            buf.Records[200] = {};
            pbs[{tabletId, 0}] = std::move(buf);
        }

        mgr.RestoreErases(pbs, alloc);

        // All erase LSNs were filtered (≤ barrier=100), so record 200 is untouched.
        auto pbIt = pbs.find({tabletId, 0});
        UNIT_ASSERT_C(pbIt != pbs.end(), "Tablet must still exist");
        UNIT_ASSERT_C(pbIt->second.Records.count(200), "Record 200 must remain untouched");
    }

    Y_UNIT_TEST(RestoreErasesNoBarrierAppliesAllLsns) {
        auto mgr = MakeManager();

        const ui64 tabletId = 1003;
        UNIT_ASSERT_VALUES_EQUAL(mgr.GetBarrier(tabletId).Lsn, 0u);

        // Erase record with LSNs: 5, 15, 25.
        {
            TPersistentBufferFastErases eh{};
            memset(&eh, 0, sizeof(eh));
            eh.Header.Flags = TPersistentBufferHeader::IS_ERASE;
            eh.Header.RecordLsn = 1;
            eh.Header.PersistentBufferUniqueId = 1;
            eh.Header.NodeId = 1; eh.Header.PDiskId = 1; eh.Header.SlotId = 1;
            eh.TabletId = tabletId;
            ui64 lsns[] = {5, 15, 25};
            for (int i = 0; i < 3; i++) {
                memcpy(eh.CompactLsns + i * 8, &lsns[i], 8);
            }
            mgr.AddErase((TPersistentBufferHeader*)&eh, /*chunkIdx=*/0, /*sectorIdx=*/3);
        }

        std::map<TPersistentBufferId, TPersistentBuffer> pbs;
        {
            TPersistentBuffer buf;
            for (ui64 lsn : {5ULL, 15ULL, 25ULL, 35ULL}) {
                buf.Records[lsn] = {};
            }
            pbs[{tabletId, 0}] = std::move(buf);
        }

        auto alloc = MakeAllocator(1024, 0);
        mgr.RestoreErases(pbs, alloc);

        // LSNs 5, 15, 25 must be erased; LSN 35 must remain.
        auto pbIt = pbs.find({tabletId, 0});
        UNIT_ASSERT_C(pbIt != pbs.end(), "Tablet must still exist (LSN 35 remains)");
        auto& records = pbIt->second.Records;
        UNIT_ASSERT_C(!records.count(5),  "LSN 5 must be erased");
        UNIT_ASSERT_C(!records.count(15), "LSN 15 must be erased");
        UNIT_ASSERT_C(!records.count(25), "LSN 25 must be erased");
        UNIT_ASSERT_C(records.count(35),  "LSN 35 must remain");
    }

    Y_UNIT_TEST(CompactRawPathSkipsDuplicates) {
        auto mgr = MakeManager();

        // oldLsns and newLsns share LSNs 20 and 30.
        std::vector<ui64> oldLsns = {10, 20, 30};
        std::vector<ui64> newLsns = {20, 30, 40};

        TPersistentBufferFastErases header{};
        memset(&header, 0, sizeof(header));
        bool ok = mgr.Compact(oldLsns, newLsns, header);
        UNIT_ASSERT(ok);

        // 4 unique LSNs fit in raw storage — IS_ERASE_COMPACT must NOT be set.
        UNIT_ASSERT_C(
            !(header.Header.Flags & TPersistentBufferHeader::IS_ERASE_COMPACT),
            "IS_ERASE_COMPACT must not be set for 4 unique LSNs");

        bool isCompact = (header.Header.Flags & TPersistentBufferHeader::IS_ERASE_COMPACT) != 0;
        auto recovered = mgr.Uncompact(header.CompactLsns, isCompact).value();
        std::vector<ui64> expected = {10ULL, 20ULL, 30ULL, 40ULL};
        UNIT_ASSERT_VALUES_EQUAL(recovered, expected);
    }

    Y_UNIT_TEST(CompactRawPathAllDuplicates) {
        auto mgr = MakeManager();

        std::vector<ui64> oldLsns = {5, 15, 25, 35};
        std::vector<ui64> newLsns = oldLsns;

        TPersistentBufferFastErases header{};
        memset(&header, 0, sizeof(header));
        bool ok = mgr.Compact(oldLsns, newLsns, header);
        UNIT_ASSERT(ok);

        UNIT_ASSERT_C(
            !(header.Header.Flags & TPersistentBufferHeader::IS_ERASE_COMPACT),
            "IS_ERASE_COMPACT must not be set for 4 unique LSNs");

        bool isCompact = (header.Header.Flags & TPersistentBufferHeader::IS_ERASE_COMPACT) != 0;
        auto recovered = mgr.Uncompact(header.CompactLsns, isCompact).value();
        UNIT_ASSERT_VALUES_EQUAL(recovered, newLsns);
    }

    Y_UNIT_TEST(CompactLeb128PathSkipsDuplicates) {
        auto mgr = MakeManager();

        // oldLsns: 1..300, newLsns: 250..550 — overlap at 250..300 (51 duplicates).
        // Unique count = 550, sum = 601 > MaxRawLsns(479) → forces LEB128 path.
        std::vector<ui64> oldLsns;
        std::vector<ui64> newLsns;
        for (ui64 i = 1; i <= 300; i++) oldLsns.push_back(i);
        for (ui64 i = 250; i <= 550; i++) newLsns.push_back(i);

        TPersistentBufferFastErases header{};
        memset(&header, 0, sizeof(header));
        bool ok = mgr.Compact(oldLsns, newLsns, header);
        UNIT_ASSERT(ok);
        UNIT_ASSERT_C(
            header.Header.Flags & TPersistentBufferHeader::IS_ERASE_COMPACT,
            "IS_ERASE_COMPACT must be set for 550 unique LSNs");

        bool isCompact = (header.Header.Flags & TPersistentBufferHeader::IS_ERASE_COMPACT) != 0;
        auto recovered = mgr.Uncompact(header.CompactLsns, isCompact).value();

        // Must recover exactly 550 unique LSNs (1..550).
        UNIT_ASSERT_VALUES_EQUAL_C(recovered.size(), 550u,
            "Exactly 550 unique LSNs must be recovered, got " << recovered.size());
        for (ui64 i = 1; i <= 550; i++) {
            UNIT_ASSERT_C(recovered[i - 1] == i, "LSN " << i << " missing after Uncompact");
        }
    }

    // ── Generation-aware barrier semantics ──────────────────────────────────

    // MoveBarrier to a higher generation must clear ALL previously accumulated
    // erase LSNs (they belong to the old generation and are no longer relevant).
    Y_UNIT_TEST(MoveBarrierNewGenerationClearsAllEraseLsns) {
        auto mgr = MakeManager();
        auto alloc = MakeAllocator(1024, 0);

        const ui64 tabletId = 2001;

        // Register erases for generation 1.
        std::vector<ui64> erasedLsns = {10, 20, 30, 40, 50};
        auto eraseResult = mgr.Erase(tabletId, /*generation=*/1, erasedLsns, alloc);
        UNIT_ASSERT(eraseResult.has_value());
        UNIT_ASSERT_VALUES_EQUAL(mgr.GetErasesCount(tabletId), 5u);

        // Move barrier to generation 2 (higher generation).
        // All erase LSNs from generation 1 must be discarded.
        TPersistentBufferSectorInfo sector = MakeSector(0, 5);
        mgr.MoveBarrier(tabletId, /*generation=*/2, /*lsn=*/1, sector);

        UNIT_ASSERT_VALUES_EQUAL_C(mgr.GetErasesCount(tabletId), 0u,
            "All erase LSNs from old generation must be cleared when barrier moves to a new generation");
    }

    // MoveBarrier within the same generation must NOT clear erase LSNs that are
    // above the new barrier LSN.
    Y_UNIT_TEST(MoveBarrierSameGenerationKeepsLsnsAboveBarrier) {
        auto mgr = MakeManager();
        auto alloc = MakeAllocator(1024, 0);

        const ui64 tabletId = 2002;

        std::vector<ui64> erasedLsns = {5, 10, 15, 20, 25};
        auto eraseResult = mgr.Erase(tabletId, /*generation=*/3, erasedLsns, alloc);
        UNIT_ASSERT(eraseResult.has_value());
        UNIT_ASSERT_VALUES_EQUAL(mgr.GetErasesCount(tabletId), 5u);

        // Move barrier within the same generation to LSN=12.
        // LSNs 5, 10 (≤12) must be removed; 15, 20, 25 must remain.
        TPersistentBufferSectorInfo sector = MakeSector(0, 6);
        mgr.MoveBarrier(tabletId, /*generation=*/3, /*lsn=*/12, sector);

        UNIT_ASSERT_VALUES_EQUAL_C(mgr.GetErasesCount(tabletId), 3u,
            "Only LSNs above the barrier must remain after MoveBarrier within the same generation");
    }

    // CanFastErase must return false when the barrier is on a different generation
    // than the one being erased.
    Y_UNIT_TEST(CanFastEraseReturnsFalseForDifferentGeneration) {
        auto mgr = MakeManager();
        auto alloc = MakeAllocator(1024, 0);

        const ui64 tabletId = 2003;

        // Set barrier at generation 1.
        TPersistentBufferSectorInfo sector = MakeSector(0, 1);
        mgr.MoveBarrier(tabletId, /*generation=*/1, /*lsn=*/10, sector);
        UNIT_ASSERT_VALUES_EQUAL(mgr.GetBarrier(tabletId).Generation, 1u);

        // Fast erase for generation 2 must be disallowed.
        UNIT_ASSERT_C(!mgr.CanFastErase(tabletId, /*generation=*/2),
            "CanFastErase must return false when barrier generation != requested generation");

        // Fast erase for generation 1 (same as barrier) must be allowed.
        UNIT_ASSERT_C(mgr.CanFastErase(tabletId, /*generation=*/1),
            "CanFastErase must return true when barrier generation == requested generation");
    }

    // CanFastErase must return false when no barrier exists yet (generation 0).
    Y_UNIT_TEST(CanFastEraseReturnsFalseWhenNoBarrier) {
        auto mgr = MakeManager();

        const ui64 tabletId = 2004;
        // No barrier set → GetBarrier returns {tabletId, 0, 0}.
        UNIT_ASSERT_C(!mgr.CanFastErase(tabletId, /*generation=*/1),
            "CanFastErase must return false when no barrier has been set");
    }

    // Erase() must reset its accumulated LSNs when called with a higher generation
    // than the one stored in the erase record.
    Y_UNIT_TEST(EraseResetsLsnsOnGenerationBump) {
        auto mgr = MakeManager();
        auto alloc = MakeAllocator(1024, 0);

        const ui64 tabletId = 2005;

        // First erase batch for generation 1.
        std::vector<ui64> batch1 = {10, 20, 30};
        auto r1 = mgr.Erase(tabletId, /*generation=*/1, batch1, alloc);
        UNIT_ASSERT(r1.has_value());
        UNIT_ASSERT_VALUES_EQUAL(mgr.GetErasesCount(tabletId), 3u);

        // Second erase batch for generation 2 (higher).
        // The old LSNs from generation 1 must be discarded; only the new batch counts.
        std::vector<ui64> batch2 = {5, 15};
        auto r2 = mgr.Erase(tabletId, /*generation=*/2, batch2, alloc);
        UNIT_ASSERT(r2.has_value());
        UNIT_ASSERT_VALUES_EQUAL_C(mgr.GetErasesCount(tabletId), 2u,
            "Erase must reset accumulated LSNs when generation increases");
    }

    // RestoreErases must preserve metadata for a generation without live records
    // without applying its erases to another generation.
    Y_UNIT_TEST(RestoreErasesKeepsMetadataForMissingGeneration) {
        auto mgr = MakeManager();
        auto alloc = MakeAllocator(1024, 0);

        const ui64 tabletId = 2006;

        // Simulate an erase record for generation 1 that was persisted.
        {
            TPersistentBufferFastErases eh{};
            memset(&eh, 0, sizeof(eh));
            eh.Header.Flags = TPersistentBufferHeader::IS_ERASE;
            eh.Header.RecordLsn = 1;
            eh.Header.PersistentBufferUniqueId = 1;
            eh.Header.NodeId = 1; eh.Header.PDiskId = 1; eh.Header.SlotId = 1;
            eh.TabletId = tabletId;
            eh.Generation = 1;
            ui64 lsns[] = {5, 15, 25};
            for (int i = 0; i < 3; i++) {
                memcpy(eh.CompactLsns + i * 8, &lsns[i], 8);
            }
            mgr.AddErase((TPersistentBufferHeader*)&eh, /*chunkIdx=*/0, /*sectorIdx=*/2);
        }
        UNIT_ASSERT_VALUES_EQUAL(mgr.GetErasesCount(tabletId), 3u);

        // persistentBuffers only has generation 2 records (generation 1 was already
        // cleaned up by RestoreBarriers or never written).
        std::map<TPersistentBufferId, TPersistentBuffer> pbs;
        {
            TPersistentBuffer buf;
            buf.Records[5] = {};
            pbs[{tabletId, 2}] = std::move(buf);
        }

        mgr.RestoreErases(pbs, alloc);

        // Keep the generation-1 erase metadata even without live records.
        // Its version must survive until a replacement is persisted.
        // The generation-2 record must remain untouched.
        UNIT_ASSERT_VALUES_EQUAL(mgr.GetErasesCount(tabletId), 3u);
        auto pbIt = pbs.find({tabletId, 2});
        UNIT_ASSERT_C(pbIt != pbs.end(), "Generation-2 record must survive");
        UNIT_ASSERT_C(pbIt->second.Records.count(5), "LSN 5 in generation 2 must not be erased");
    }

    // RestoreBarriers must remove all records from older generations when the
    // barrier is on a newer generation.
    Y_UNIT_TEST(RestoreBarriersRemovesOldGenerationRecords) {
        auto mgr = MakeManager();
        auto alloc = MakeAllocator(1024, 0);

        const ui64 tabletId = 2007;

        // Set up a barrier at generation 2, LSN=5.
        {
            TPersistentBufferBarriers bh{};
            memset(&bh, 0, sizeof(bh));
            memcpy(bh.Header.Signature, TPersistentBufferHeader::PersistentBufferHeaderSignature, 16);
            bh.Header.Flags = TPersistentBufferHeader::IS_BARRIER;
            bh.Header.RecordLsn = 1;
            bh.Header.PersistentBufferUniqueId = 1;
            bh.Header.NodeId = 1; bh.Header.PDiskId = 1; bh.Header.SlotId = 1;
            bh.Header.RecordIdx = 0;
            bh.Barriers[0] = {tabletId, /*Generation=*/2, /*Lsn=*/5};
            mgr.AddBarrier((TPersistentBufferHeader*)&bh, /*chunkIdx=*/0, /*sectorIdx=*/1);
        }

        // persistentBuffers has records from generation 1 (old) and generation 2 (current).
        std::map<TPersistentBufferId, TPersistentBuffer> pbs;
        {
            // Generation 1 records — all must be removed.
            TPersistentBuffer buf1;
            buf1.Records[1] = {};
            buf1.Records[100] = {};
            pbs[{tabletId, 1}] = std::move(buf1);

            // Generation 2 records — LSN ≤ 5 removed, LSN > 5 kept.
            TPersistentBuffer buf2;
            buf2.Records[3] = {};   // ≤ barrier LSN 5 → removed
            buf2.Records[10] = {};  // > barrier LSN 5 → kept
            pbs[{tabletId, 2}] = std::move(buf2);
        }

        mgr.RestoreBarriers(pbs, alloc);

        // Generation 1 must be completely gone.
        UNIT_ASSERT_C(pbs.find({tabletId, 1}) == pbs.end(),
            "All generation-1 records must be removed when barrier is at generation 2");

        // Generation 2: only LSN > 5 must survive.
        auto it2 = pbs.find({tabletId, 2});
        UNIT_ASSERT_C(it2 != pbs.end(), "Generation-2 entry must still exist");
        UNIT_ASSERT_C(!it2->second.Records.count(3), "LSN 3 (≤ barrier) must be removed");
        UNIT_ASSERT_C(it2->second.Records.count(10), "LSN 10 (> barrier) must remain");
    }

    // LSN 1 in generation 2 must be independent from LSN 1 in generation 1.
    // Writing LSN 1 in gen=2 after LSN 1 in gen=1 must not be treated as a duplicate.
    Y_UNIT_TEST(LsnResetAcrossGenerations) {
        auto mgr = MakeManager();
        auto alloc = MakeAllocator(1024, 0);

        const ui64 tabletId = 2008;

        // Erase LSN 1 in generation 1.
        std::vector<ui64> batch1 = {1, 2};
        auto r1 = mgr.Erase(tabletId, /*generation=*/1, batch1, alloc);
        UNIT_ASSERT(r1.has_value());
        UNIT_ASSERT_VALUES_EQUAL(mgr.GetErasesCount(tabletId), 2u);

        // Now erase LSN 1 in generation 2 — must start fresh.
        std::vector<ui64> batch2 = {1, 2};
        auto r2 = mgr.Erase(tabletId, /*generation=*/2, batch2, alloc);
        UNIT_ASSERT(r2.has_value());
        // After generation bump, old LSNs are cleared; only the new batch (2 LSNs) counts.
        UNIT_ASSERT_VALUES_EQUAL_C(mgr.GetErasesCount(tabletId), 2u,
            "LSN counter must reset when generation increases");
    }

    // MoveBarrier to a new generation must update the stored barrier generation.
    Y_UNIT_TEST(MoveBarrierUpdatesGeneration) {
        auto mgr = MakeManager();

        const ui64 tabletId = 2009;

        TPersistentBufferSectorInfo s1 = MakeSector(0, 1);
        mgr.MoveBarrier(tabletId, /*generation=*/1, /*lsn=*/10, s1);
        UNIT_ASSERT_VALUES_EQUAL(mgr.GetBarrier(tabletId).Generation, 1u);
        UNIT_ASSERT_VALUES_EQUAL(mgr.GetBarrier(tabletId).Lsn, 10u);

        TPersistentBufferSectorInfo s2 = MakeSector(0, 2);
        mgr.MoveBarrier(tabletId, /*generation=*/2, /*lsn=*/1, s2);
        UNIT_ASSERT_VALUES_EQUAL_C(mgr.GetBarrier(tabletId).Generation, 2u,
            "Barrier generation must be updated after MoveBarrier to a new generation");
        UNIT_ASSERT_VALUES_EQUAL_C(mgr.GetBarrier(tabletId).Lsn, 1u,
            "Barrier LSN must be set to the new value after generation bump");
    }

    // RestoreBarriers with duplicate barrier records: the one with the higher
    // generation (or higher LSN within the same generation) must win.
    Y_UNIT_TEST(RestoreBarriersDuplicateHigherGenerationWins) {
        auto mgr = MakeManager();
        auto alloc = MakeAllocator(1024, 0);

        const ui64 tabletId = 2010;

        // First barrier record: generation 1, LSN 50.
        {
            TPersistentBufferBarriers bh{};
            memset(&bh, 0, sizeof(bh));
            memcpy(bh.Header.Signature, TPersistentBufferHeader::PersistentBufferHeaderSignature, 16);
            bh.Header.Flags = TPersistentBufferHeader::IS_BARRIER;
            bh.Header.RecordLsn = 1;
            bh.Header.PersistentBufferUniqueId = 1;
            bh.Header.NodeId = 1; bh.Header.PDiskId = 1; bh.Header.SlotId = 1;
            bh.Header.RecordIdx = 0;
            bh.Barriers[0] = {tabletId, /*Generation=*/1, /*Lsn=*/50};
            mgr.AddBarrier((TPersistentBufferHeader*)&bh, /*chunkIdx=*/0, /*sectorIdx=*/1);
        }

        // Second barrier record (different sector): generation 2, LSN 5.
        // Higher generation must win even though LSN is lower.
        {
            TPersistentBufferBarriers bh{};
            memset(&bh, 0, sizeof(bh));
            memcpy(bh.Header.Signature, TPersistentBufferHeader::PersistentBufferHeaderSignature, 16);
            bh.Header.Flags = TPersistentBufferHeader::IS_BARRIER;
            bh.Header.RecordLsn = 2;
            bh.Header.PersistentBufferUniqueId = 1;
            bh.Header.NodeId = 1; bh.Header.PDiskId = 1; bh.Header.SlotId = 1;
            bh.Header.RecordIdx = 0;
            bh.Barriers[0] = {tabletId, /*Generation=*/2, /*Lsn=*/5};
            mgr.AddBarrier((TPersistentBufferHeader*)&bh, /*chunkIdx=*/0, /*sectorIdx=*/2);
        }

        // persistentBuffers: only generation-2 records survive (gen-1 was cleaned up).
        std::map<TPersistentBufferId, TPersistentBuffer> pbs;
        {
            TPersistentBuffer buf;
            buf.Records[10] = {};
            pbs[{tabletId, 2}] = std::move(buf);
        }

        mgr.RestoreBarriers(pbs, alloc);

        // The generation-2 barrier (LSN=5) must be active.
        UNIT_ASSERT_VALUES_EQUAL_C(mgr.GetBarrier(tabletId).Generation, 2u,
            "Higher-generation barrier must win during restore");
        UNIT_ASSERT_VALUES_EQUAL_C(mgr.GetBarrier(tabletId).Lsn, 5u,
            "Barrier LSN must match the winning (higher-generation) record");
    }

    // A barrier header read from disk (checksums disabled) whose RecordIdx leaves MaxHeadersWithoutChecksum
    // or more indexes below it without a header must not grow the barrier table: RecordIdx is used as a
    // vector index.
    Y_UNIT_TEST(RestoreBarriersSkipsUncheckedRecordIdxWithoutHeadersBelow) {
        constexpr ui32 bound = TPersistentBufferBarriers::MaxHeadersWithoutChecksum;
        for (const ui32 recordIdx : {bound, bound + 1000, Max<ui32>() - 1, Max<ui32>()}) {
            auto mgr = MakeManager();
            auto header = MakeBarrierHeader(recordIdx, /*recordLsn=*/1, /*checksumsDisabled=*/true);
            header.Barriers[0] = {100, 1, 5, 0};
            // The header is still recognised as a barrier header, but RestoreBarriers does not place it.
            UNIT_ASSERT_C(mgr.AddBarrier(&header.Header, 0, 1), recordIdx);
            std::map<TPersistentBufferId, TPersistentBuffer> buffers;
            auto alloc = MakeAllocator();
            mgr.RestoreBarriers(buffers, alloc);
            UNIT_ASSERT_VALUES_EQUAL_C(mgr.PersistentBufferBarriers.size(), 0, recordIdx);
            UNIT_ASSERT_C(!mgr.HasBarrier(100), recordIdx);
        }
    }

    // A written barrier header always has a nonzero RecordLsn; a zero one must not grow the table.
    Y_UNIT_TEST(AddBarrierRejectsZeroRecordLsn) {
        auto mgr = MakeManager();
        auto header = MakeBarrierHeader(/*recordIdx=*/7, /*recordLsn=*/0, /*checksumsDisabled=*/true);
        header.Barriers[0] = {100, 1, 5, 0};
        UNIT_ASSERT(mgr.AddBarrier(&header.Header, 0, 1));
        UNIT_ASSERT_VALUES_EQUAL(mgr.PersistentBufferBarriers.size(), 0);
    }

    // MaxBarriersLimit gates every new registration, so with a zero limit a registration must not
    // create header 0.
    Y_UNIT_TEST(CanMoveBarrierRespectsZeroLimitOnEmptyTable) {
        UNIT_ASSERT(!MakeManager(/*barriersLimit=*/0).CanMoveBarrier(100));
        UNIT_ASSERT(MakeManager(/*barriersLimit=*/1).CanMoveBarrier(100));
    }

    // MaxHeadersWithoutChecksum - 1 is the last RecordIdx accepted without a checksum regardless of the
    // other headers on disk and of the configured limit.
    Y_UNIT_TEST(AddBarrierAcceptsLastRecordIdxInsideUncheckedBound) {
        constexpr ui32 lastIdx = TPersistentBufferBarriers::MaxHeadersWithoutChecksum - 1;
        auto mgr = MakeManager();
        auto header = MakeBarrierHeader(lastIdx, /*recordLsn=*/1, /*checksumsDisabled=*/true);
        header.Barriers[0] = {100, 1, 5, 0};
        UNIT_ASSERT(mgr.AddBarrier(&header.Header, 0, 1));
        UNIT_ASSERT_VALUES_EQUAL(mgr.PersistentBufferBarriers.size(), lastIdx + 1);
        UNIT_ASSERT_VALUES_EQUAL(mgr.PersistentBufferBarriers[lastIdx].Header.Barriers[0].Lsn, 5);
    }

    // The configured limit takes no part in restore: an unchecked header at or above it (but below the
    // format bound) is restored together with its registrations.
    Y_UNIT_TEST(AddBarrierAcceptsUncheckedRecordIdxAboveConfiguredLimit) {
        auto mgr = MakeManager(/*barriersLimit=*/1);
        auto header = MakeBarrierHeader(/*recordIdx=*/1, /*recordLsn=*/1, /*checksumsDisabled=*/true);
        header.Barriers[0] = {100, 1, 5, 0};
        UNIT_ASSERT(mgr.AddBarrier(&header.Header, 0, 1));
        UNIT_ASSERT_VALUES_EQUAL(mgr.PersistentBufferBarriers.size(), 2);
        std::map<TPersistentBufferId, TPersistentBuffer> buffers;
        auto alloc = MakeAllocator();
        mgr.RestoreBarriers(buffers, alloc);
        UNIT_ASSERT(mgr.HasBarrier(100));
        UNIT_ASSERT_VALUES_EQUAL(mgr.GetBarrier(100).Lsn, 5);
    }

    // A table is dense when written: every index below a header has a header on disk too. So headers
    // without a checksum at or above MaxHeadersWithoutChecksum are kept when the indexes below them have
    // headers on disk, whatever order restore finds the headers in.
    Y_UNIT_TEST(RestoreBarriersKeepsUncheckedHeadersBeyondBoundOfDenseTable) {
        constexpr ui32 bound = TPersistentBufferBarriers::MaxHeadersWithoutChecksum;
        constexpr ui32 count = bound + 2;
        for (bool reverse : {false, true}) {
            auto mgr = MakeManager();
            // Header idx is in sector idx.
            auto alloc = MakeAllocator(/*sectorsInChunk=*/count);
            for (ui32 i = 0; i < count; ++i) {
                const ui32 idx = reverse ? count - 1 - i : i;
                auto header = MakeBarrierHeader(idx, /*recordLsn=*/1, /*checksumsDisabled=*/true);
                header.Barriers[0] = {1000 + idx, 1, 5, 0};
                UNIT_ASSERT_C(mgr.AddBarrier(&header.Header, 0, idx), idx << " " << reverse);
            }
            std::map<TPersistentBufferId, TPersistentBuffer> buffers;
            mgr.RestoreBarriers(buffers, alloc);
            UNIT_ASSERT_VALUES_EQUAL_C(mgr.PersistentBufferBarriers.size(), count, reverse);
            for (const ui32 idx : {0u, bound - 1, bound, bound + 1}) {
                UNIT_ASSERT_C(mgr.HasBarrier(1000 + idx), idx << " " << reverse);
                UNIT_ASSERT_VALUES_EQUAL_C(mgr.GetBarrier(1000 + idx).Lsn, 5, idx << " " << reverse);
            }
        }
    }

    // Copies of a header at or above the bound replace each other by RecordLsn like the copies of any
    // other header, whether they have a checksum or not.
    Y_UNIT_TEST(RestoreBarriersPrefersNewerCopyBeyondUncheckedBound) {
        constexpr ui32 bound = TPersistentBufferBarriers::MaxHeadersWithoutChecksum;
        constexpr ui32 count = bound + 2;
        // Header idx without a checksum is in sector idx; the copies with a checksum follow them.
        constexpr ui32 olderVerifiedSector = count;
        constexpr ui32 newerVerifiedSector = count + 1;
        for (bool reverse : {false, true}) {
            auto mgr = MakeManager();
            auto alloc = MakeAllocator(/*sectorsInChunk=*/count + 2);
            const auto addVerifiedCopies = [&] {
                // Older than the copy without a checksum at index bound.
                auto older = MakeBarrierHeader(bound, /*recordLsn=*/1, /*checksumsDisabled=*/false);
                older.Barriers[0] = {1000 + bound, 1, 3, 0};
                UNIT_ASSERT_C(mgr.AddBarrier(&older.Header, 0, olderVerifiedSector), reverse);
                // Newer than the copy without a checksum at index bound + 1.
                auto newer = MakeBarrierHeader(bound + 1, /*recordLsn=*/2, /*checksumsDisabled=*/false);
                newer.Barriers[0] = {1000 + bound + 1, 1, 7, 0};
                UNIT_ASSERT_C(mgr.AddBarrier(&newer.Header, 0, newerVerifiedSector), reverse);
            };
            if (reverse) {
                addVerifiedCopies();
            }
            for (ui32 i = 0; i < count; ++i) {
                const ui32 idx = reverse ? count - 1 - i : i;
                auto header = MakeBarrierHeader(idx, /*recordLsn=*/idx == bound ? 2 : 1, /*checksumsDisabled=*/true);
                header.Barriers[0] = {1000 + idx, 1, 5, 0};
                UNIT_ASSERT_C(mgr.AddBarrier(&header.Header, 0, idx), idx << " " << reverse);
            }
            if (!reverse) {
                addVerifiedCopies();
            }
            std::map<TPersistentBufferId, TPersistentBuffer> buffers;
            mgr.RestoreBarriers(buffers, alloc);
            UNIT_ASSERT_VALUES_EQUAL_C(mgr.PersistentBufferBarriers.size(), count, reverse);
            UNIT_ASSERT_VALUES_EQUAL_C(mgr.GetBarrier(1000 + bound).Lsn, 5, reverse);
            UNIT_ASSERT_VALUES_EQUAL_C(mgr.GetBarrier(1000 + bound + 1).Lsn, 7, reverse);
            const auto& atBound = mgr.PersistentBufferBarriers[bound];
            UNIT_ASSERT_VALUES_EQUAL_C(atBound.ChunkIdx, 0, reverse);
            UNIT_ASSERT_VALUES_EQUAL_C(atBound.SectorIdx, bound, reverse);
            const auto& aboveBound = mgr.PersistentBufferBarriers[bound + 1];
            UNIT_ASSERT_VALUES_EQUAL_C(aboveBound.ChunkIdx, 0, reverse);
            UNIT_ASSERT_VALUES_EQUAL_C(aboveBound.SectorIdx, newerVerifiedSector, reverse);
        }
    }

    // Of two copies without a checksum of a header at or above the bound the one with the larger
    // RecordLsn is kept, whatever order restore finds them in.
    Y_UNIT_TEST(RestoreBarriersPrefersNewerOfTwoUncheckedCopiesBeyondUncheckedBound) {
        constexpr ui32 bound = TPersistentBufferBarriers::MaxHeadersWithoutChecksum;
        constexpr ui32 olderSector = 1;
        constexpr ui32 newerSector = 2;
        for (bool newerFirst : {false, true}) {
            auto mgr = MakeManager();
            auto alloc = MakeAllocator(/*sectorsInChunk=*/16);
            // With a header at index 0, bound - 1 indexes below bound have no header, so index bound is accepted.
            auto first = MakeBarrierHeader(/*recordIdx=*/0, /*recordLsn=*/1, /*checksumsDisabled=*/true);
            first.Barriers[0] = {1000, 1, 3, 0};
            UNIT_ASSERT_C(mgr.AddBarrier(&first.Header, 0, 0), newerFirst);
            auto older = MakeBarrierHeader(bound, /*recordLsn=*/1, /*checksumsDisabled=*/true);
            older.Barriers[0] = {2000, 1, 5, 0};
            auto newer = MakeBarrierHeader(bound, /*recordLsn=*/2, /*checksumsDisabled=*/true);
            newer.Barriers[0] = {2000, 1, 7, 0};
            if (newerFirst) {
                UNIT_ASSERT_C(mgr.AddBarrier(&newer.Header, 0, newerSector), newerFirst);
                UNIT_ASSERT_C(mgr.AddBarrier(&older.Header, 0, olderSector), newerFirst);
            } else {
                UNIT_ASSERT_C(mgr.AddBarrier(&older.Header, 0, olderSector), newerFirst);
                UNIT_ASSERT_C(mgr.AddBarrier(&newer.Header, 0, newerSector), newerFirst);
            }
            std::map<TPersistentBufferId, TPersistentBuffer> buffers;
            mgr.RestoreBarriers(buffers, alloc);
            UNIT_ASSERT_VALUES_EQUAL_C(mgr.PersistentBufferBarriers.size(), bound + 1, newerFirst);
            UNIT_ASSERT_VALUES_EQUAL_C(mgr.GetBarrier(1000).Lsn, 3, newerFirst);
            UNIT_ASSERT_VALUES_EQUAL_C(mgr.GetBarrier(2000).Lsn, 7, newerFirst);
            const auto& atBound = mgr.PersistentBufferBarriers[bound];
            UNIT_ASSERT_VALUES_EQUAL_C(atBound.ChunkIdx, 0, newerFirst);
            UNIT_ASSERT_VALUES_EQUAL_C(atBound.SectorIdx, newerSector, newerFirst);
            UNIT_ASSERT_VALUES_EQUAL_C(atBound.Header.Header.RecordLsn, 2, newerFirst);
        }
    }

    // A header without a checksum is accepted when fewer than MaxHeadersWithoutChecksum indexes below its
    // RecordIdx have no barrier header on disk. Each such index costs an empty entry of 4 KiB, so this
    // bounds the memory a damaged RecordIdx can cost.
    Y_UNIT_TEST(RestoreBarriersCountsMissingHeadersBelowUncheckedRecordIdx) {
        constexpr ui32 bound = TPersistentBufferBarriers::MaxHeadersWithoutChecksum;
        constexpr ui32 headersBelow = 10;
        for (const bool accepted : {true, false}) {
            // With headers at indexes 0-9, RecordIdx bound + 9 leaves bound - 1 indexes below it without a
            // header and is accepted; RecordIdx bound + 10 leaves bound of them and is skipped.
            const ui32 recordIdx = accepted ? bound + headersBelow - 1 : bound + headersBelow;
            const ui64 tabletId = accepted ? 5000 : 5001;
            auto mgr = MakeManager();
            // Header idx is in sector idx, the header at recordIdx in sector headersBelow.
            auto alloc = MakeAllocator(/*sectorsInChunk=*/16);
            const ui32 freeBefore = alloc.GetFreeSpace();
            for (ui32 idx = 0; idx < headersBelow; ++idx) {
                auto header = MakeBarrierHeader(idx, /*recordLsn=*/1, /*checksumsDisabled=*/true);
                header.Barriers[0] = {1000 + idx, 1, 5, 0};
                UNIT_ASSERT_C(mgr.AddBarrier(&header.Header, 0, idx), idx);
            }
            auto header = MakeBarrierHeader(recordIdx, /*recordLsn=*/1, /*checksumsDisabled=*/true);
            header.Barriers[0] = {tabletId, 1, 5, 0};
            UNIT_ASSERT_C(mgr.AddBarrier(&header.Header, 0, headersBelow), accepted);
            std::map<TPersistentBufferId, TPersistentBuffer> buffers;
            mgr.RestoreBarriers(buffers, alloc);
            for (ui32 idx = 0; idx < headersBelow; ++idx) {
                UNIT_ASSERT_C(mgr.HasBarrier(1000 + idx), idx << " " << accepted);
            }
            if (accepted) {
                UNIT_ASSERT(mgr.HasBarrier(tabletId));
                UNIT_ASSERT_VALUES_EQUAL(mgr.GetBarrier(tabletId).Lsn, 5);
                UNIT_ASSERT_VALUES_EQUAL(mgr.PersistentBufferBarriers.size(), recordIdx + 1);
                for (ui32 idx = headersBelow; idx < recordIdx; ++idx) {
                    UNIT_ASSERT_VALUES_EQUAL_C(mgr.PersistentBufferBarriers[idx].ChunkIdx, Max<ui32>(), idx);
                }
                UNIT_ASSERT_VALUES_EQUAL(freeBefore - alloc.GetFreeSpace(), headersBelow + 1);
            } else {
                UNIT_ASSERT(!mgr.HasBarrier(tabletId));
                UNIT_ASSERT_VALUES_EQUAL(mgr.PersistentBufferBarriers.size(), headersBelow);
                UNIT_ASSERT_VALUES_EQUAL(freeBefore - alloc.GetFreeSpace(), headersBelow);
            }
        }
    }

    // An acknowledged removal must not depend on a later MaxBarriersLimit. A registration in a header
    // at or above the limit is still restored, so it cannot be registered again elsewhere, and its
    // removal replaces that header; a restart with a higher limit must not bring it back.
    Y_UNIT_TEST(RemovedBarrierAboveLimitDoesNotReappearWithHigherLimit) {
        auto header0 = MakeBarrierHeader(/*recordIdx=*/0, /*recordLsn=*/1, /*checksumsDisabled=*/true);
        header0.Barriers[0] = {100, 1, 5, 0};
        // Header 0 is full, so it has no free slot for a new registration.
        for (ui32 i = 1; i < TPersistentBufferBarriers::MaxBarriersPerHeader; ++i) {
            header0.Barriers[i] = {1000 + i, 1, 5, 0};
        }
        auto header1 = MakeBarrierHeader(/*recordIdx=*/1, /*recordLsn=*/1, /*checksumsDisabled=*/true);
        header1.Barriers[0] = {200, 1, 7, 0};

        auto mgr = MakeManager(/*barriersLimit=*/1);
        auto alloc = MakeAllocator();
        UNIT_ASSERT(mgr.AddBarrier(&header0.Header, 0, 1));
        UNIT_ASSERT(mgr.AddBarrier(&header1.Header, 0, 2));
        std::map<TPersistentBufferId, TPersistentBuffer> buffers;
        mgr.RestoreBarriers(buffers, alloc);
        UNIT_ASSERT(mgr.HasBarrier(100));
        UNIT_ASSERT(mgr.HasBarrier(200));

        auto [oldChunkIdx, oldSectorIdx, replacement] = mgr.RemoveBarrier(200, MakeSector(0, 3));
        UNIT_ASSERT_VALUES_EQUAL(oldChunkIdx, 0);
        UNIT_ASSERT_VALUES_EQUAL(oldSectorIdx, 2);
        UNIT_ASSERT(!mgr.HasBarrier(200));
        // The slot freed in header 1 is at the limit, so it is not offered to a new registration.
        UNIT_ASSERT(!mgr.CanMoveBarrier(300));
        UNIT_ASSERT_VALUES_EQUAL(replacement.Header.Header.RecordIdx, 1);
        UNIT_ASSERT_GT(replacement.Header.Header.RecordLsn, header1.Header.RecordLsn);
        // As written while checksums are disabled.
        auto replacementHeader = replacement.Header;
        replacementHeader.Header.Flags |= TPersistentBufferHeader::CHECKSUMS_DISABLED;

        for (bool reverse : {false, true}) {
            auto restored = MakeManager(/*barriersLimit=*/2);
            auto restoredAlloc = MakeAllocator();
            UNIT_ASSERT(restored.AddBarrier(&header0.Header, 0, 1));
            // The old copy of header 1 may survive on disk, and recovery can find both copies in either order.
            if (reverse) {
                UNIT_ASSERT(restored.AddBarrier(&replacementHeader.Header, 0, 3));
                UNIT_ASSERT(restored.AddBarrier(&header1.Header, 0, 2));
            } else {
                UNIT_ASSERT(restored.AddBarrier(&header1.Header, 0, 2));
                UNIT_ASSERT(restored.AddBarrier(&replacementHeader.Header, 0, 3));
            }
            std::map<TPersistentBufferId, TPersistentBuffer> restoredBuffers;
            restored.RestoreBarriers(restoredBuffers, restoredAlloc);
            UNIT_ASSERT_C(restored.HasBarrier(100), reverse);
            UNIT_ASSERT_C(!restored.HasBarrier(200), reverse);
        }
    }

    // A limit lowered below the number of existing headers refuses a new registration even when an
    // existing header has free slots, while a registered tablet can still move its barrier.
    Y_UNIT_TEST(CanMoveBarrierRefusesNewRegistrationInHeaderAtLimit) {
        auto header = MakeBarrierHeader(/*recordIdx=*/0, /*recordLsn=*/1, /*checksumsDisabled=*/false);
        header.Barriers[0] = {100, 1, 5, 0};
        auto mgr = MakeManager(/*barriersLimit=*/0);
        auto alloc = MakeAllocator();
        UNIT_ASSERT(mgr.AddBarrier(&header.Header, 0, 1));
        std::map<TPersistentBufferId, TPersistentBuffer> buffers;
        mgr.RestoreBarriers(buffers, alloc);
        UNIT_ASSERT(mgr.HasBarrier(100));
        UNIT_ASSERT_VALUES_EQUAL(mgr.FreeBarrierPosition, 1);

        UNIT_ASSERT(!mgr.CanMoveBarrier(200));
        UNIT_ASSERT(mgr.CanMoveBarrier(100));
        auto [oldChunkIdx, oldSectorIdx, moved] = mgr.MoveBarrier(100, 1, 10, MakeSector(0, 2));
        UNIT_ASSERT_VALUES_EQUAL(oldChunkIdx, 0);
        UNIT_ASSERT_VALUES_EQUAL(oldSectorIdx, 1);
        UNIT_ASSERT_VALUES_EQUAL(moved.Header.Header.RecordIdx, 0);
        UNIT_ASSERT_VALUES_EQUAL(mgr.GetBarrier(100).Lsn, 10);
        UNIT_ASSERT_VALUES_EQUAL(mgr.FreeBarrierPosition, 1);
        UNIT_ASSERT(!mgr.HasBarrier(200));
    }

    // A new registration does not take a hole of a header at or above the limit, although restore found
    // that hole last; it takes the hole below the limit.
    Y_UNIT_TEST(MoveBarrierSkipsHolesAtOrAboveLimit) {
        auto header0 = MakeBarrierHeader(/*recordIdx=*/0, /*recordLsn=*/1, /*checksumsDisabled=*/false);
        // Header 0 is full but for position 0.
        for (ui32 i = 1; i < TPersistentBufferBarriers::MaxBarriersPerHeader; ++i) {
            header0.Barriers[i] = {1000 + i, 1, 5, 0};
        }
        auto header1 = MakeBarrierHeader(/*recordIdx=*/1, /*recordLsn=*/1, /*checksumsDisabled=*/false);
        header1.Barriers[1] = {101, 1, 5, 0};
        auto mgr = MakeManager(/*barriersLimit=*/1);
        auto alloc = MakeAllocator();
        UNIT_ASSERT(mgr.AddBarrier(&header0.Header, 0, 1));
        UNIT_ASSERT(mgr.AddBarrier(&header1.Header, 0, 2));
        std::map<TPersistentBufferId, TPersistentBuffer> buffers;
        mgr.RestoreBarriers(buffers, alloc);
        // Each header has a hole at position 0; only the one of header 0 is below the limit.
        UNIT_ASSERT_VALUES_EQUAL(mgr.PersistentBufferBarrierHoles.size(), 1);
        UNIT_ASSERT_VALUES_EQUAL(mgr.PersistentBufferBarrierHoles.back().BarrierIdx, 0);

        UNIT_ASSERT(mgr.CanMoveBarrier(200));
        auto [oldChunkIdx, oldSectorIdx, moved] = mgr.MoveBarrier(200, 1, 1, MakeSector(0, 3));
        UNIT_ASSERT_VALUES_EQUAL(oldChunkIdx, 0);
        UNIT_ASSERT_VALUES_EQUAL(oldSectorIdx, 1);
        UNIT_ASSERT_VALUES_EQUAL(moved.Header.Header.RecordIdx, 0);
        const auto location = mgr.PersistentBufferBarriersLocation.at({200, 0});
        UNIT_ASSERT_VALUES_EQUAL(location.BarrierIdx, 0);
        UNIT_ASSERT_VALUES_EQUAL(location.Position, 0);
        UNIT_ASSERT(mgr.PersistentBufferBarrierHoles.empty());
    }

    // A new registration may take neither a hole nor the free tail of a header at or above the limit.
    Y_UNIT_TEST(CanMoveBarrierRefusesFreeSlotsOnlyAtOrAboveLimit) {
        auto header0 = MakeBarrierHeader(/*recordIdx=*/0, /*recordLsn=*/1, /*checksumsDisabled=*/false);
        for (ui32 i = 0; i < TPersistentBufferBarriers::MaxBarriersPerHeader; ++i) {
            header0.Barriers[i] = {1000 + i, 1, 5, 0};
        }
        auto header1 = MakeBarrierHeader(/*recordIdx=*/1, /*recordLsn=*/1, /*checksumsDisabled=*/false);
        header1.Barriers[1] = {100, 1, 5, 0};
        auto mgr = MakeManager(/*barriersLimit=*/1);
        auto alloc = MakeAllocator();
        UNIT_ASSERT(mgr.AddBarrier(&header0.Header, 0, 1));
        UNIT_ASSERT(mgr.AddBarrier(&header1.Header, 0, 2));
        std::map<TPersistentBufferId, TPersistentBuffer> buffers;
        mgr.RestoreBarriers(buffers, alloc);
        // Header 1 has a hole at position 0 and a free tail from position 2.
        UNIT_ASSERT_VALUES_EQUAL(mgr.FreeBarrierPosition, 2);

        UNIT_ASSERT(!mgr.CanMoveBarrier(200));
        UNIT_ASSERT(mgr.CanMoveBarrier(100));
        UNIT_ASSERT(mgr.CanMoveBarrier(1000));
    }

    // In a header that is not the last one, the slots after its last registration are free slots like
    // any other. Here header 0 was full when header 1 was created, and then the registration in its last
    // slot was removed.
    Y_UNIT_TEST(RestoreBarriersOffersFreeSlotsAfterLastRegistrationOfNonLastHeader) {
        constexpr ui32 lastPosition = TPersistentBufferBarriers::MaxBarriersPerHeader - 1;
        auto header0 = MakeBarrierHeader(/*recordIdx=*/0, /*recordLsn=*/2, /*checksumsDisabled=*/true);
        for (ui32 i = 0; i < lastPosition; ++i) {
            header0.Barriers[i] = {100 + i, 1, 5, 0};
        }
        auto header1 = MakeBarrierHeader(/*recordIdx=*/1, /*recordLsn=*/1, /*checksumsDisabled=*/true);
        header1.Barriers[0] = {9000, 1, 5, 0};
        auto mgr = MakeManager(/*barriersLimit=*/1);
        auto alloc = MakeAllocator();
        UNIT_ASSERT(mgr.AddBarrier(&header0.Header, 0, 1));
        UNIT_ASSERT(mgr.AddBarrier(&header1.Header, 0, 2));
        std::map<TPersistentBufferId, TPersistentBuffer> buffers;
        mgr.RestoreBarriers(buffers, alloc);
        UNIT_ASSERT(mgr.HasBarrier(9000));

        // Header 1 is at the limit, so the last slot of header 0 is the only one a new registration may take.
        constexpr ui64 newTabletId = 100000;
        UNIT_ASSERT(mgr.CanMoveBarrier(newTabletId));
        auto [oldChunkIdx, oldSectorIdx, moved] = mgr.MoveBarrier(newTabletId, 1, 1, MakeSector(0, 3));
        UNIT_ASSERT_VALUES_EQUAL(oldChunkIdx, 0);
        UNIT_ASSERT_VALUES_EQUAL(oldSectorIdx, 1);
        UNIT_ASSERT_VALUES_EQUAL(moved.Header.Header.RecordIdx, 0);
        const auto location = mgr.PersistentBufferBarriersLocation.at({newTabletId, 0});
        UNIT_ASSERT_VALUES_EQUAL(location.BarrierIdx, 0);
        UNIT_ASSERT_VALUES_EQUAL(location.Position, lastPosition);
        UNIT_ASSERT(!mgr.CanMoveBarrier(newTabletId + 1));
    }

    // The free tail of the last header is handed out through FreeBarrierPosition, so it is not listed among
    // the holes. Every other free slot is listed exactly once, also in a header without registrations.
    Y_UNIT_TEST(RestoreBarriersOffersEveryFreeSlotOnce) {
        // Header 0 is on disk without registrations, as left after every registration in it was removed.
        const auto header0 = MakeBarrierHeader(/*recordIdx=*/0, /*recordLsn=*/3, /*checksumsDisabled=*/true);
        auto header1 = MakeBarrierHeader(/*recordIdx=*/1, /*recordLsn=*/1, /*checksumsDisabled=*/true);
        header1.Barriers[0] = {100, 1, 5, 0};
        header1.Barriers[2] = {101, 1, 5, 0};
        auto mgr = MakeManager();
        auto alloc = MakeAllocator();
        UNIT_ASSERT(mgr.AddBarrier(&header0.Header, 0, 1));
        UNIT_ASSERT(mgr.AddBarrier(&header1.Header, 0, 2));
        std::map<TPersistentBufferId, TPersistentBuffer> buffers;
        mgr.RestoreBarriers(buffers, alloc);
        UNIT_ASSERT(mgr.HasBarrier(100));
        UNIT_ASSERT(mgr.HasBarrier(101));

        // All slots of header 0 and position 1 of header 1.
        std::set<std::pair<ui32, ui32>> expected{{1, 1}};
        for (ui32 position = 0; position < TPersistentBufferBarriers::MaxBarriersPerHeader; ++position) {
            expected.emplace(0, position);
        }
        std::set<std::pair<ui32, ui32>> holes;
        for (const auto& hole : mgr.PersistentBufferBarrierHoles) {
            UNIT_ASSERT_C(holes.emplace(hole.BarrierIdx, hole.Position).second, hole.BarrierIdx << ":" << hole.Position);
        }
        UNIT_ASSERT(holes == expected);
        UNIT_ASSERT_VALUES_EQUAL(mgr.FreeBarrierPosition, 3);
    }

    // A last header without registrations, as left after every registration in it was removed, is all
    // free tail: none of its slots is listed as a hole, and the next registration takes its slot 0.
    Y_UNIT_TEST(RestoreBarriersKeepsSlotsOfEmptyLastHeaderOutOfHoles) {
        auto header0 = MakeBarrierHeader(/*recordIdx=*/0, /*recordLsn=*/1, /*checksumsDisabled=*/true);
        for (ui32 i = 0; i < TPersistentBufferBarriers::MaxBarriersPerHeader; ++i) {
            header0.Barriers[i] = {100 + i, 1, 5, 0};
        }
        const auto header1 = MakeBarrierHeader(/*recordIdx=*/1, /*recordLsn=*/3, /*checksumsDisabled=*/true);
        auto mgr = MakeManager();
        auto alloc = MakeAllocator();
        UNIT_ASSERT(mgr.AddBarrier(&header0.Header, 0, 1));
        UNIT_ASSERT(mgr.AddBarrier(&header1.Header, 0, 2));
        std::map<TPersistentBufferId, TPersistentBuffer> buffers;
        mgr.RestoreBarriers(buffers, alloc);
        UNIT_ASSERT(mgr.PersistentBufferBarrierHoles.empty());
        UNIT_ASSERT_VALUES_EQUAL(mgr.FreeBarrierPosition, 0);

        constexpr ui64 newTabletId = 100000;
        UNIT_ASSERT(mgr.CanMoveBarrier(newTabletId));
        mgr.MoveBarrier(newTabletId, 1, 1, MakeSector(0, 3));
        const auto location = mgr.PersistentBufferBarriersLocation.at({newTabletId, 0});
        UNIT_ASSERT_VALUES_EQUAL(location.BarrierIdx, 1);
        UNIT_ASSERT_VALUES_EQUAL(location.Position, 0);
        UNIT_ASSERT_VALUES_EQUAL(mgr.FreeBarrierPosition, 1);
    }

    // LEB128 deltas of a compact erase record come from disk: a run of continuation bytes longer
    // than a ui64 can hold must be reported as malformed instead of shifting by >= 64 bits.
    Y_UNIT_TEST(UncompactRejectsOverlongLeb128Delta) {
        auto mgr = MakeManager();
        auto header = MakeCompactEraseHeader(100);
        // Eleven 0xFF bytes: rejected by the top-bits check of the tenth byte (shift 63).
        memset(header.CompactLsns + sizeof(ui64), 0xFF, 11);
        header.CompactLsns[sizeof(ui64) + 11] = 0x01;
        UNIT_ASSERT(!mgr.Uncompact(header.CompactLsns, true).has_value());

        // 0x80 bytes keep the continuation bit without setting payload bits, so the 10th byte passes the
        // top-bits check and only the shift >= 64 guard rejects the 11th.
        header = MakeCompactEraseHeader(100);
        memset(header.CompactLsns + sizeof(ui64), 0x80, 12);
        header.CompactLsns[sizeof(ui64) + 12] = 0x01;
        UNIT_ASSERT(!mgr.Uncompact(header.CompactLsns, true).has_value());
    }

    // A delta whose continuation byte is the last byte of the buffer is unterminated.
    Y_UNIT_TEST(UncompactRejectsUnterminatedDeltaAtBufferEnd) {
        auto mgr = MakeManager();
        auto header = MakeCompactEraseHeader(100);
        // Terminated two-byte deltas (129) up to the end of the buffer, then one continuation byte.
        static_assert((TPersistentBufferFastErases::ErasesBufferSize - sizeof(ui64)) % 2 == 1);
        for (size_t pos = sizeof(ui64); pos < TPersistentBufferFastErases::ErasesBufferSize; ++pos) {
            header.CompactLsns[pos] = (pos - sizeof(ui64)) % 2 == 0 ? 0x81 : 0x01;
        }
        UNIT_ASSERT(!mgr.Uncompact(header.CompactLsns, true).has_value());
        // Without the trailing continuation byte the same buffer is a valid list of deltas.
        header.CompactLsns[TPersistentBufferFastErases::ErasesBufferSize - 1] = 0x00;
        const auto lsns = mgr.Uncompact(header.CompactLsns, true);
        UNIT_ASSERT(lsns.has_value());
        UNIT_ASSERT_VALUES_EQUAL(lsns->size(), 1 + (TPersistentBufferFastErases::ErasesBufferSize - sizeof(ui64)) / 2);
    }

    Y_UNIT_TEST(UncompactRejectsDeltaOverflowingUi64) {
        auto mgr = MakeManager();
        auto header = MakeCompactEraseHeader(100);
        // Ten bytes encode a delta >= 2^63; 0x7F in the last byte sets bits above bit 63.
        ui8* p = header.CompactLsns + sizeof(ui64);
        memset(p, 0xFF, 9);
        p[9] = 0x7F;
        UNIT_ASSERT(!mgr.Uncompact(header.CompactLsns, true).has_value());

        // prev + delta wrapping around ui64 is malformed too.
        header = MakeCompactEraseHeader(Max<ui64>() - 1);
        header.CompactLsns[sizeof(ui64)] = 0x05;
        UNIT_ASSERT(!mgr.Uncompact(header.CompactLsns, true).has_value());
    }

    // Compact writes every delta in the shortest form, so a multi-byte delta never ends in a byte
    // without payload. Such a byte is damage: read as a zero delta it would end the list early, and a
    // truncated erase list would replace an intact older one.
    Y_UNIT_TEST(UncompactRejectsDeltaWithEmptyLastByte) {
        auto mgr = MakeManager();
        // Delta 128 is written as 0x80 0x01; with the last byte damaged to 0x00 it reads as a zero delta.
        auto header = MakeCompactEraseHeader(100);
        ui8* p = header.CompactLsns + sizeof(ui64);
        p[0] = 0x05;
        p[1] = 0x80;
        p[2] = 0x00;
        p[3] = 0x07;
        UNIT_ASSERT(!mgr.Uncompact(header.CompactLsns, true).has_value());

        // The same holds for a nonzero delta: 0x81 0x00 is a padded form of 1.
        p[1] = 0x81;
        UNIT_ASSERT(!mgr.Uncompact(header.CompactLsns, true).has_value());

        // A single zero byte is the terminator Compact pads the list with.
        p[1] = 0x00;
        const auto lsns = mgr.Uncompact(header.CompactLsns, true);
        UNIT_ASSERT(lsns.has_value());
        const std::vector<ui64> expected = {100, 105};
        UNIT_ASSERT_VALUES_EQUAL(*lsns, expected);
    }

    // A damaged erase record must not replace an intact older one, in whichever order restore finds them.
    Y_UNIT_TEST(AddEraseKeepsOlderRecordWhenNewerIsMalformed) {
        auto intact = MakeCompactEraseHeader(100);
        intact.Header.Flags = TPersistentBufferHeader::IS_ERASE | TPersistentBufferHeader::IS_ERASE_COMPACT
            | TPersistentBufferHeader::CHECKSUMS_DISABLED;
        intact.Header.RecordLsn = 1;
        intact.TabletId = 100;
        intact.Generation = 1;
        intact.CompactLsns[sizeof(ui64)] = 0x05;
        auto damaged = intact;
        damaged.Header.RecordLsn = 2;
        damaged.CompactLsns[sizeof(ui64) + 1] = 0x80;
        for (bool reverse : {false, true}) {
            auto mgr = MakeManager();
            if (reverse) {
                UNIT_ASSERT(!mgr.AddErase(&damaged.Header, 0, 2));
                UNIT_ASSERT(mgr.AddErase(&intact.Header, 0, 1));
            } else {
                UNIT_ASSERT(mgr.AddErase(&intact.Header, 0, 1));
                UNIT_ASSERT(!mgr.AddErase(&damaged.Header, 0, 2));
            }
            UNIT_ASSERT_VALUES_EQUAL_C(mgr.GetErasesCount(100), 2, reverse);
            UNIT_ASSERT_VALUES_EQUAL_C(mgr.Erases.at({100, 0}).HeaderLsn, 1, reverse);
            UNIT_ASSERT_VALUES_EQUAL_C(mgr.Erases.at({100, 0}).SectorIdx, 1, reverse);
        }
    }

    // Compact zero-fills the buffer after the list, so in a header without a checksum a nonzero byte after
    // the terminator means the list was cut short by damage; such a header must not replace an intact
    // older one.
    Y_UNIT_TEST(AddEraseKeepsOlderRecordWhenNewerIsTruncated) {
        for (bool isCompact : {true, false}) {
            const auto [intact, damaged] = MakeTruncatedEraseHeaders(isCompact, /*checksumsDisabled=*/true);
            for (bool reverse : {false, true}) {
                auto mgr = MakeManager();
                if (reverse) {
                    UNIT_ASSERT_C(!mgr.AddErase(&damaged.Header, 0, 2), "isCompact " << isCompact);
                    UNIT_ASSERT_C(mgr.AddErase(&intact.Header, 0, 1), "isCompact " << isCompact);
                } else {
                    UNIT_ASSERT_C(mgr.AddErase(&intact.Header, 0, 1), "isCompact " << isCompact);
                    UNIT_ASSERT_C(!mgr.AddErase(&damaged.Header, 0, 2), "isCompact " << isCompact);
                }
                UNIT_ASSERT_VALUES_EQUAL_C(mgr.GetErasesCount(100), 2, "isCompact " << isCompact << " reverse " << reverse);
                UNIT_ASSERT_VALUES_EQUAL_C(mgr.Erases.at({100, 0}).HeaderLsn, 1, "isCompact " << isCompact << " reverse " << reverse);
                UNIT_ASSERT_VALUES_EQUAL_C(mgr.Erases.at({100, 0}).SectorIdx, 1, "isCompact " << isCompact << " reverse " << reverse);
            }
        }
    }

    // A checksum-verified header is taken as written: headers written before the tail was zero-filled can
    // have other bytes after the terminator.
    Y_UNIT_TEST(AddEraseAcceptsBytesAfterTerminatorInChecksummedRecord) {
        for (bool isCompact : {true, false}) {
            const auto damaged = MakeTruncatedEraseHeaders(isCompact, /*checksumsDisabled=*/false).second;
            auto mgr = MakeManager();
            UNIT_ASSERT_C(mgr.AddErase(&damaged.Header, 0, 2), "isCompact " << isCompact);
            UNIT_ASSERT_VALUES_EQUAL_C(mgr.GetErasesCount(100), 2, "isCompact " << isCompact);
        }
    }

    Y_UNIT_TEST(UncompactAcceptsMaxLengthLeb128Delta) {
        auto mgr = MakeManager();
        auto header = MakeCompactEraseHeader(1);
        // delta = 2^63 - 1 is the largest nine-byte delta, the last byte without continuation bit.
        ui8* p = header.CompactLsns + sizeof(ui64);
        memset(p, 0xFF, 8);
        p[8] = 0x7F;
        auto lsns = mgr.Uncompact(header.CompactLsns, true);
        UNIT_ASSERT(lsns.has_value());
        std::vector<ui64> expected = {1, 1 + (Max<ui64>() >> 1)};
        UNIT_ASSERT_VALUES_EQUAL(*lsns, expected);

        // delta = 2^63 takes ten bytes: the tenth byte, at shift 63, may carry payload 1.
        header = MakeCompactEraseHeader(1);
        p = header.CompactLsns + sizeof(ui64);
        memset(p, 0x80, 9);
        p[9] = 0x01;
        lsns = mgr.Uncompact(header.CompactLsns, true);
        UNIT_ASSERT(lsns.has_value());
        expected = {1, 1 + (ui64(1) << 63)};
        UNIT_ASSERT_VALUES_EQUAL(*lsns, expected);
    }

    Y_UNIT_TEST(AddEraseIgnoresMalformedCompactRecord) {
        auto mgr = MakeManager();
        auto header = MakeCompactEraseHeader(100);
        header.Header.Flags = TPersistentBufferHeader::IS_ERASE | TPersistentBufferHeader::IS_ERASE_COMPACT
            | TPersistentBufferHeader::CHECKSUMS_DISABLED;
        header.Header.RecordLsn = 1;
        header.TabletId = 100;
        header.Generation = 1;
        memset(header.CompactLsns + sizeof(ui64), 0xFF, 12);
        UNIT_ASSERT(!mgr.AddErase(&header.Header, 0, 1));
        UNIT_ASSERT_VALUES_EQUAL(mgr.GetErasesCount(100), 0);
        UNIT_ASSERT(mgr.Erases.empty());
    }

    // A damaged RecordIdx below the format bound leaves empty slots below it. They have no sector on
    // disk, so restore must neither mark them occupied nor leave them as headers that cannot be written.
    Y_UNIT_TEST(RestoreBarriersToleratesEmptySlotsBelowRecordIdx) {
        // Headers 0-5 put the table at its limit, so a registration cannot add a header.
        auto mgr = MakeManager(/*barriersLimit=*/6);
        auto header = MakeBarrierHeader(/*recordIdx=*/5, /*recordLsn=*/1, /*checksumsDisabled=*/true);
        // The last header is full, so it has no free tail either.
        for (ui32 i = 0; i < TPersistentBufferBarriers::MaxBarriersPerHeader; ++i) {
            header.Barriers[i] = {100 + i, 1, 5, 0};
        }
        UNIT_ASSERT(mgr.AddBarrier(&header.Header, 0, 1));
        UNIT_ASSERT_VALUES_EQUAL(mgr.PersistentBufferBarriers.size(), 6);

        // Chunk 0 has two owned, free sectors and sector 1 is the real barrier sector. An entry without
        // a sector must not be marked occupied: it would name chunk 0 sector 0 once per entry and abort.
        TPersistentBufferSpaceAllocator alloc(/*sectorsInChunk=*/2);
        alloc.AddNewChunk(0);
        std::map<TPersistentBufferId, TPersistentBuffer> buffers;
        mgr.RestoreBarriers(buffers, alloc);
        UNIT_ASSERT_VALUES_EQUAL(alloc.GetFreeSpace(), 1);
        UNIT_ASSERT_VALUES_EQUAL(mgr.PersistentBufferBarriersLocation.size(), TPersistentBufferBarriers::MaxBarriersPerHeader);
        UNIT_ASSERT(mgr.HasBarrier(100));
        UNIT_ASSERT_VALUES_EQUAL(mgr.GetBarrier(100).Lsn, 5);
        for (ui32 i = 0; i < 5; ++i) {
            const auto& placeholder = mgr.PersistentBufferBarriers[i];
            UNIT_ASSERT_VALUES_EQUAL(placeholder.ChunkIdx, Max<ui32>());
            UNIT_ASSERT_VALUES_EQUAL(placeholder.Header.Header.RecordIdx, i);
            UNIT_ASSERT(placeholder.Header.Header.Flags & TPersistentBufferHeader::IS_BARRIER);
            UNIT_ASSERT(memcmp(placeholder.Header.Header.Signature, TPersistentBufferHeader::PersistentBufferHeaderSignature, 16) == 0);
        }

        // The slots of the empty entries are reusable, so registrations are not starved by them even
        // when the table is at its limit and the last header is full: only those holes are left.
        UNIT_ASSERT_VALUES_EQUAL(mgr.FreeBarrierPosition, TPersistentBufferBarriers::MaxBarriersPerHeader);
        UNIT_ASSERT_VALUES_EQUAL(mgr.PersistentBufferBarrierHoles.size(), 5 * TPersistentBufferBarriers::MaxBarriersPerHeader);
        constexpr ui64 newTabletId = 100000;
        UNIT_ASSERT(mgr.CanMoveBarrier(newTabletId));
        // Sector 0 is the free one; sector 1 holds the barrier header restored above.
        auto [oldChunkIdx, oldSectorIdx, moved] = mgr.MoveBarrier(newTabletId, 1, 1, MakeSector(0, 0));
        Y_UNUSED(oldSectorIdx);
        UNIT_ASSERT_VALUES_EQUAL(oldChunkIdx, Max<ui32>());
        const auto location = mgr.PersistentBufferBarriersLocation.at({newTabletId, 0});
        UNIT_ASSERT_LT(location.BarrierIdx, 5u);
        UNIT_ASSERT_VALUES_EQUAL(moved.Header.Header.RecordIdx, location.BarrierIdx);
        UNIT_ASSERT_VALUES_EQUAL(moved.Header.Header.RecordLsn, 1);
        UNIT_ASSERT_VALUES_EQUAL(moved.ChunkIdx, 0);
        UNIT_ASSERT_VALUES_EQUAL(moved.SectorIdx, 0);
        UNIT_ASSERT_VALUES_EQUAL(mgr.GetBarrier(newTabletId).Lsn, 1);
        UNIT_ASSERT_VALUES_EQUAL(mgr.FreeBarrierPosition, TPersistentBufferBarriers::MaxBarriersPerHeader);
    }

    // Empty entries below a restored RecordIdx offer their slots to new registrations only when their
    // own index is below the limit.
    Y_UNIT_TEST(RestoreBarriersOffersEmptySlotsOnlyBelowLimit) {
        auto mgr = MakeManager(/*barriersLimit=*/2);
        auto header = MakeBarrierHeader(/*recordIdx=*/5, /*recordLsn=*/1, /*checksumsDisabled=*/true);
        for (ui32 i = 0; i < TPersistentBufferBarriers::MaxBarriersPerHeader; ++i) {
            header.Barriers[i] = {100 + i, 1, 5, 0};
        }
        UNIT_ASSERT(mgr.AddBarrier(&header.Header, 0, 1));
        auto alloc = MakeAllocator();
        std::map<TPersistentBufferId, TPersistentBuffer> buffers;
        mgr.RestoreBarriers(buffers, alloc);
        UNIT_ASSERT_VALUES_EQUAL(mgr.PersistentBufferBarriers.size(), 6);
        // Entries 0-4 are empty, but only 0 and 1 are below the limit.
        UNIT_ASSERT_VALUES_EQUAL(mgr.PersistentBufferBarrierHoles.size(), 2 * TPersistentBufferBarriers::MaxBarriersPerHeader);
        for (const auto& hole : mgr.PersistentBufferBarrierHoles) {
            UNIT_ASSERT_LT(hole.BarrierIdx, 2u);
        }

        constexpr ui64 newTabletId = 100000;
        UNIT_ASSERT(mgr.CanMoveBarrier(newTabletId));
        mgr.MoveBarrier(newTabletId, 1, 1, MakeSector(0, 2));
        UNIT_ASSERT_LT(mgr.PersistentBufferBarriersLocation.at({newTabletId, 0}).BarrierIdx, 2u);
    }

    Y_UNIT_TEST(BatchLayoutValidation) {
        constexpr ui32 sectorSize = 4096;
        constexpr ui32 first = sizeof(TPersistentBufferHeader);
        constexpr ui32 recHdr = sizeof(TPersistentBufferLsnRecordHeader);
        constexpr ui32 loc = sizeof(TPersistentBufferSectorInfo);
        std::vector<ui8> sector(sectorSize, 0);
        auto* header = reinterpret_cast<TPersistentBufferHeader*>(sector.data());
        auto record = [&](size_t offset) {
            return reinterpret_cast<TPersistentBufferLsnRecordHeader*>(sector.data() + offset);
        };

        // HeaderDataSize is set to where the records of a consistent header end, so that each invalid case
        // below fails for its stated reason.
        header->BatchSize = 0;
        header->HeaderDataSize = first;
        UNIT_ASSERT(IsPersistentBufferBatchLayoutValid(*header, sectorSize));

        // A record always spans a whole, nonzero number of sectors. A record without data sectors would
        // end right after its header.
        header->BatchSize = 1;
        header->HeaderDataSize = first + recHdr;
        UNIT_ASSERT(!IsPersistentBufferBatchLayoutValid(*header, sectorSize));
        header->HeaderDataSize = first + recHdr + loc;
        record(first)->Size = sectorSize - 1;
        UNIT_ASSERT(!IsPersistentBufferBatchLayoutValid(*header, sectorSize));
        record(first)->Size = sectorSize + 5;
        UNIT_ASSERT(!IsPersistentBufferBatchLayoutValid(*header, sectorSize));
        record(first)->Size = sectorSize;
        UNIT_ASSERT(IsPersistentBufferBatchLayoutValid(*header, sectorSize));

        // A single record of the maximum size (with payload checksums) fits; one more sector does not.
        record(first)->Size = 128 * sectorSize;
        record(first)->Flags = TPersistentBufferLsnRecordHeader::HAS_PAYLOAD_CHECKSUMS;
        header->HeaderDataSize = first + recHdr + 128 * (loc + sizeof(ui64));
        UNIT_ASSERT(IsPersistentBufferBatchLayoutValid(*header, sectorSize));
        record(first)->Size = 129 * sectorSize;
        header->HeaderDataSize = first + recHdr + 129 * (loc + sizeof(ui64));
        UNIT_ASSERT(!IsPersistentBufferBatchLayoutValid(*header, sectorSize));

        // Two records of 100 sectors: the location arrays fit, the payload checksum arrays do not.
        memset(sector.data(), 0, sector.size());
        header->BatchSize = 2;
        const ui32 second = first + recHdr + 100 * loc;
        record(first)->Size = 100 * sectorSize;
        record(second)->Size = 100 * sectorSize;
        header->HeaderDataSize = second + recHdr + 100 * loc;
        UNIT_ASSERT(IsPersistentBufferBatchLayoutValid(*header, sectorSize));
        memset(sector.data() + second, 0, recHdr);
        const ui32 secondWithChecksums = first + recHdr + 100 * (loc + sizeof(ui64));
        record(first)->Flags = TPersistentBufferLsnRecordHeader::HAS_PAYLOAD_CHECKSUMS;
        record(secondWithChecksums)->Size = 100 * sectorSize;
        record(secondWithChecksums)->Flags = TPersistentBufferLsnRecordHeader::HAS_PAYLOAD_CHECKSUMS;
        header->HeaderDataSize = secondWithChecksums + recHdr + 100 * (loc + sizeof(ui64));
        UNIT_ASSERT(!IsPersistentBufferBatchLayoutValid(*header, sectorSize));

        // A later bad record invalidates the whole header.
        memset(sector.data(), 0, sector.size());
        header->BatchSize = 2;
        record(first)->Size = 100 * sectorSize;
        record(second)->Size = 129 * sectorSize;
        header->HeaderDataSize = second + recHdr + 129 * loc;
        UNIT_ASSERT(!IsPersistentBufferBatchLayoutValid(*header, sectorSize));

        // BatchSize larger than the sector can hold: every record is valid but they run out of space.
        memset(sector.data(), 0, sector.size());
        constexpr ui32 oneSectorRecordSize = recHdr + loc;
        constexpr ui32 fitting = (sectorSize - first) / oneSectorRecordSize;
        for (ui32 i = 0; i < fitting; ++i) {
            record(first + i * oneSectorRecordSize)->Size = sectorSize;
        }
        header->BatchSize = fitting;
        header->HeaderDataSize = first + fitting * oneSectorRecordSize;
        UNIT_ASSERT(IsPersistentBufferBatchLayoutValid(*header, sectorSize));
        header->BatchSize = fitting + 1;
        header->HeaderDataSize = first + (fitting + 1) * oneSectorRecordSize;
        UNIT_ASSERT(!IsPersistentBufferBatchLayoutValid(*header, sectorSize));
        header->BatchSize = Max<ui32>();
        UNIT_ASSERT(!IsPersistentBufferBatchLayoutValid(*header, sectorSize));
    }

    // The batch ends exactly at the end of the sector: valid; a sector one byte smaller: invalid.
    Y_UNIT_TEST(BatchLayoutValidationExactFit) {
        constexpr ui32 exactSize = sizeof(TPersistentBufferHeader) + sizeof(TPersistentBufferLsnRecordHeader)
            + 2 * sizeof(TPersistentBufferSectorInfo);
        std::vector<ui8> sector(2 * exactSize, 0);
        auto* header = reinterpret_cast<TPersistentBufferHeader*>(sector.data());
        header->BatchSize = 1;
        header->HeaderDataSize = exactSize;
        reinterpret_cast<TPersistentBufferLsnRecordHeader*>(sector.data() + sizeof(TPersistentBufferHeader))->Size = 2 * exactSize;
        UNIT_ASSERT(IsPersistentBufferBatchLayoutValid(*header, exactSize));
        reinterpret_cast<TPersistentBufferLsnRecordHeader*>(sector.data() + sizeof(TPersistentBufferHeader))->Size = 2 * (exactSize - 1);
        UNIT_ASSERT(!IsPersistentBufferBatchLayoutValid(*header, exactSize - 1));
    }

    // Both writers store in HeaderDataSize the exact end of the last record's metadata, so a header whose
    // records end anywhere else is invalid, even when they fit the sector.
    Y_UNIT_TEST(BatchLayoutValidationHeaderDataSize) {
        constexpr ui32 sectorSize = 4096;
        constexpr ui32 first = sizeof(TPersistentBufferHeader);
        constexpr ui32 end = first + sizeof(TPersistentBufferLsnRecordHeader) + sizeof(TPersistentBufferSectorInfo);
        std::vector<ui8> sector(sectorSize, 0);
        auto* header = reinterpret_cast<TPersistentBufferHeader*>(sector.data());
        auto* record = reinterpret_cast<TPersistentBufferLsnRecordHeader*>(sector.data() + first);
        header->BatchSize = 1;
        record->Size = sectorSize;
        header->HeaderDataSize = end;
        UNIT_ASSERT(IsPersistentBufferBatchLayoutValid(*header, sectorSize));
        for (const ui32 headerDataSize : {end - 1, end + 1, 0u, sectorSize, Max<ui32>()}) {
            header->HeaderDataSize = headerDataSize;
            UNIT_ASSERT_C(!IsPersistentBufferBatchLayoutValid(*header, sectorSize), "headerDataSize " << headerDataSize);
        }

        // A damaged Size or Flags moves the end of the records away from HeaderDataSize.
        header->HeaderDataSize = end;
        record->Size = 2 * sectorSize;
        UNIT_ASSERT(!IsPersistentBufferBatchLayoutValid(*header, sectorSize));
        record->Size = sectorSize;
        record->Flags = TPersistentBufferLsnRecordHeader::HAS_PAYLOAD_CHECKSUMS;
        UNIT_ASSERT(!IsPersistentBufferBatchLayoutValid(*header, sectorSize));
        record->Flags = TPersistentBufferLsnRecordHeader::NONE;
        UNIT_ASSERT(IsPersistentBufferBatchLayoutValid(*header, sectorSize));

        // An empty batch ends right after the header.
        header->BatchSize = 0;
        UNIT_ASSERT(!IsPersistentBufferBatchLayoutValid(*header, sectorSize));
        for (const ui32 headerDataSize : {first - 1, first + 1, 0u, sectorSize}) {
            header->HeaderDataSize = headerDataSize;
            UNIT_ASSERT_C(!IsPersistentBufferBatchLayoutValid(*header, sectorSize), "headerDataSize " << headerDataSize);
        }
        header->HeaderDataSize = first;
        UNIT_ASSERT(IsPersistentBufferBatchLayoutValid(*header, sectorSize));
    }

} // Y_UNIT_TEST_SUITE

} // namespace NKikimr::NDDisk
