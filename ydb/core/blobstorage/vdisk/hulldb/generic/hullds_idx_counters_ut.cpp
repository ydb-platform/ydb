#include "hullds_idx.h"

#include <ydb/core/blobstorage/vdisk/hulldb/base/hullds_arena.h>
#include <ydb/core/blobstorage/vdisk/hulldb/base/hullds_ut.h>
#include <ydb/core/blobstorage/vdisk/hulldb/hull_ds_all.h>

#include <library/cpp/testing/unittest/registar.h>

namespace NKikimr {

Y_UNIT_TEST_SUITE(TLevelIndexMonitoring) {
    Y_UNIT_TEST(FullHullSnapshotReleasesRetiredMetadataSkipLists) {
        TTestContexts context;
        const auto hullCtx = context.GetHullCtx();
        const auto arena = std::make_shared<TRopeArena>(&TRopeArenaBackend::Allocate);
        const auto& settings = context.GetLevelIndexSettings();
        THullDs hull(hullCtx);
        hull.LogoBlobs = MakeIntrusive<TLogoBlobsDs>(settings, arena);
        hull.Blocks = MakeIntrusive<TBlocksDs>(settings, arena);
        hull.Barriers = MakeIntrusive<TBarriersDs>(settings, arena);
        hull.LogoBlobs->LoadCompleted();
        hull.Blocks->LoadCompleted();
        hull.Barriers->LoadCompleted();

        const auto indexBytes = context.GetVCtx()->FreshIndex.GetCounter();
        const TKeyBlock block(1);
        const TKeyBarrier barrier(1, 0, 1, 1, false);
        const TBarrierIngress ingress(ui8(0));
        hull.Blocks->PutToFresh(1, block, TMemRecBlock(1));
        hull.Barriers->PutToFresh(2, barrier, TMemRecBarrier(1, 2, ingress));
        auto snapshot = hull.GetSnapshot(nullptr);
        hull.Blocks->PutToFresh(3, block, TMemRecBlock(2));
        hull.Barriers->PutToFresh(4, barrier, TMemRecBarrier(1, 2, TBarrierIngress(ui8(1))));
        hull.Blocks->PutToFresh(5, TKeyBlock(2), TMemRecBlock(1));
        hull.Barriers->PutToFresh(6, TKeyBarrier(2, 0, 1, 1, false), TMemRecBarrier(1, 2, ingress));

        auto retire = [&](auto& index) {
            UNIT_ASSERT(index.NeedsFreshCompaction(0, true));
            auto segment = index.FindFreshSegmentForCompaction();
            const i64 beforeRetirement = indexBytes->Val();
            index.FreshCompactionSstCreated(std::move(segment));
            index.FreshCompactionFinished();
            UNIT_ASSERT_LT(indexBytes->Val(), beforeRetirement);
        };
        retire(*hull.Blocks);
        retire(*hull.Barriers);

        TBlocksSnapshot::TIndexForwardIterator blocks(hullCtx, &snapshot.BlocksSnap);
        blocks.SeekToFirst();
        UNIT_ASSERT(blocks.Valid());
        UNIT_ASSERT(blocks.GetCurKey() == block);
        UNIT_ASSERT_VALUES_EQUAL(blocks.GetMemRec().BlockedGeneration, 1);
        blocks.Next();
        UNIT_ASSERT(!blocks.Valid());

        TBarriersSnapshot::TIndexForwardIterator barriers(hullCtx, &snapshot.BarriersSnap);
        barriers.SeekToFirst();
        UNIT_ASSERT(barriers.Valid());
        UNIT_ASSERT(barriers.GetCurKey() == barrier);
        UNIT_ASSERT_VALUES_EQUAL(barriers.GetMemRec().CollectGen, 1);
        UNIT_ASSERT_VALUES_EQUAL(barriers.GetMemRec().CollectStep, 2);
        UNIT_ASSERT_VALUES_EQUAL(barriers.GetMemRec().Ingress.Raw(), ingress.Raw());
        barriers.Next();
        UNIT_ASSERT(!barriers.Valid());
    }

    Y_UNIT_TEST(SortedTotalsIncludeLevelsBeyondCounterLimit) {
        using TIndex = TLevelIndex<TKeyLogoBlob, TMemRecLogoBlob>;
        using TSst = TIndex::TLevelSegment;
        constexpr ui32 MaxCounterLevels = NMonGroup::TLsmAllLevelsStat::MaxCounterLevels;

        TTestContexts context(8u << 20);
        auto index = MakeIntrusive<TIndex>(context.GetLevelIndexSettings(),
            std::make_shared<TRopeArena>(&TRopeArenaBackend::Allocate));
        index->LoadCompleted();
        auto counters = MakeIntrusive<NMonitoring::TDynamicCounters>();
        NMonGroup::TLsmAllLevelsStat stat(counters);

        auto checkSorted = [&](const NMonGroup::TLsmLevelStats& expected) {
            UNIT_ASSERT_VALUES_EQUAL(stat.SortedLevels.SstNum().Val(), expected.SstNum);
            UNIT_ASSERT_VALUES_EQUAL(stat.SortedLevels.NumItems().Val(), expected.NumItems);
            UNIT_ASSERT_VALUES_EQUAL(stat.SortedLevels.NumItemsInplaced().Val(), expected.NumItemsInplaced);
            UNIT_ASSERT_VALUES_EQUAL(stat.SortedLevels.NumItemsHuge().Val(), expected.NumItemsHuge);
            UNIT_ASSERT_VALUES_EQUAL(stat.SortedLevels.DataInplaced().Val(), expected.DataInplaced);
            UNIT_ASSERT_VALUES_EQUAL(stat.SortedLevels.DataHuge().Val(), expected.DataHuge);
        };
        auto addSst = [&](ui32 level, ui32 scale) {
            auto sst = MakeIntrusive<TSst>(context.GetVCtx());
            TTrackableVector<TSst::TRec> records(TMemoryConsumer(context.GetVCtx()->SstIndex));
            for (ui32 i = 0; i < 10 * scale; ++i) {
                TMemRecLogoBlob memRec;
                if (i < 2 * scale) {
                    memRec.SetDiskBlob(TDiskPart(1, i * 10, 10));
                } else if (i < 5 * scale) {
                    memRec.SetHugeBlob(TDiskPart(2, i * 10, 10));
                }
                records.emplace_back(TKeyLogoBlob(TLogoBlobID(1, 1, i + 1, 0, 10, 0, 1)), memRec);
            }
            sst->LoadLinearIndex(records);
            sst->Info.Items = 10 * scale;
            sst->Info.ItemsWithInplacedData = 2 * scale;
            sst->Info.ItemsWithHugeData = 3 * scale;
            sst->Info.InplaceDataTotalSize = 20 * scale;
            sst->Info.HugeDataTotalSize = 30 * scale;
            if (level == 0) {
                index->CurSlice->Level0.Put(sst);
            } else {
                index->CurSlice->SortedLevels[level - 1].Put(sst);
            }
        };

        for (ui32 i = 0; i <= MaxCounterLevels; ++i) {
            index->CurSlice->SortedLevels.emplace_back(TKeyLogoBlob());
        }
        index->UpdateLevelStat(stat);
        checkSorted({});

        addSst(0, 1);
        addSst(1, 2);
        addSst(MaxCounterLevels - 1, 3);
        index->UpdateLevelStat(stat);
        checkSorted({2, 50, 10, 15, 100, 150});
        UNIT_ASSERT_VALUES_EQUAL(stat.Levels[MaxCounterLevels - 1]->SstNum(), 1);

        auto& sorted = index->CurSlice->SortedLevels;
        std::swap(sorted[MaxCounterLevels - 2], sorted[MaxCounterLevels - 1]);
        index->UpdateLevelStat(stat);
        checkSorted({2, 50, 10, 15, 100, 150});
        UNIT_ASSERT_VALUES_EQUAL(stat.Levels[MaxCounterLevels - 1]->SstNum(), 0);
        UNIT_ASSERT_VALUES_EQUAL(index->GetIndexSnapshot().AllLevelsDataInplaced, 120);

        addSst(MaxCounterLevels + 1, 4);
        index->UpdateLevelStat(stat);
        checkSorted({3, 90, 18, 27, 180, 270});
        UNIT_ASSERT_VALUES_EQUAL(index->GetIndexSnapshot().AllLevelsDataInplaced, 200);
        UNIT_ASSERT(!stat.Group->FindSubgroup("level", ToString(MaxCounterLevels)));

        sorted.clear();
        index->UpdateLevelStat(stat);
        checkSorted({});
        UNIT_ASSERT_VALUES_EQUAL(stat.Levels[1]->SstNum(), 0);
        UNIT_ASSERT_VALUES_EQUAL(stat.Levels[0]->SstNum(), 1);
        UNIT_ASSERT_VALUES_EQUAL(stat.Levels[0]->NumItems(), 10);
        UNIT_ASSERT_VALUES_EQUAL(index->GetIndexSnapshot().AllLevelsDataInplaced, 20);
    }
}

} // namespace NKikimr
