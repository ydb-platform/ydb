#include "barriers_tree.h"
#include "barriers_essence.h"
#include <util/random/fast.h>
#include <ydb/library/testlib/helpers.h>

#include <util/stream/null.h>

//#define STR Cerr
#define STR Cnull

namespace NKikimr {

    Y_UNIT_TEST_SUITE(TBlobStorageBarriersTreeTest) {

        class TWriter {
        public:
            TWriter()
                : Info(MakeIntrusive<TBlobStorageGroupInfo>(TBlobStorageGroupType::Erasure4Plus2Block, 1u, 4u))
            {
                TVDiskID vdisk0(0, 1, 0, 0 /*domain*/, 0 /*vdisk*/);
                TVDiskID vdisk1(0, 1, 0, 1 /*domain*/, 0 /*vdisk*/);
                TVDiskID vdisk2(0, 1, 0, 2 /*domain*/, 0 /*vdisk*/);
                TVDiskID vdisk3(0, 1, 0, 3 /*domain*/, 0 /*vdisk*/);
                Cache0 = TIngressCache::Create(Info->PickTopology(), vdisk0);
                Cache1 = TIngressCache::Create(Info->PickTopology(), vdisk1);
                Cache2 = TIngressCache::Create(Info->PickTopology(), vdisk2);
                Cache3 = TIngressCache::Create(Info->PickTopology(), vdisk3);
            }

            void Write(NBarriers::TMemView &memView, const TKeyBarrier &key, ui32 collectGen, ui32 collectStep) {
                for (const auto &x : {Cache0, Cache1, Cache2, Cache3}) {
                    TMemRecBarrier memRec(collectGen, collectStep, TBarrierIngress(x.Get()));
                    memView.Update(key, memRec);
                }
            }

            TIngressCachePtr GetCache0() const {
                return Cache0;
            }

            TIngressCachePtr GetCache1() const {
                return Cache1;
            }

            TBlobStorageGroupType GetGType() const {
                return Info->Type;
            }

            TIntrusivePtr<TBlobStorageGroupInfo> Info;

        private:
            TIngressCachePtr Cache0;
            TIngressCachePtr Cache1;
            TIngressCachePtr Cache2;
            TIngressCachePtr Cache3;
        };

        Y_UNIT_TEST(BarrierQuorumChangesWithRealmRoles) {
            using TDC = NKikimrBlobStorage::TDataCenterState;
            using TState = NKikimrBlobStorage::TGroupState;
            auto makeInfo = [](ui32 generation, TMirror3dcGroupState state) {
                TBlobStorageGroupInfo::TDynamicInfo dynamic(TGroupId::Zero(), generation);
                dynamic.Mirror3dcState = state;
                return MakeIntrusive<TBlobStorageGroupInfo>(TBlobStorageGroupInfo::TTopology(
                    TBlobStorageGroupType::ErasureMirror3dc, 3, 3, 1), std::move(dynamic), "");
            };
            TIntrusivePtr<TBlobStorageGroupInfo> normal = makeInfo(1, {});
            TIntrusivePtr<TBlobStorageGroupInfo> solo = makeInfo(2,
                {TState::DC_SOLO_INV1, {TDC::EXCLUDED, TDC::INCLUDED, TDC::EXCLUDED}});
            TIngressCachePtr cache = TIngressCache::Create(normal->PickTopology(), normal->GetVDiskId(3));
            NBarriers::TMemView view(cache, normal, true, false);
            TKeyBarrier pending(42, 1, 15, 2, false);
            TBarrierIngress ingress = TBarrierIngress::CreateFromRaw(0b000111000);
            view.Update(TKeyBarrier(42, 1, 15, 1, false), TMemRecBarrier(14, 100, ingress));
            view.Update(pending, TMemRecBarrier(14, 200, TBarrierIngress(ui8(3))));
            NBarriers::TMemViewSnap before = view.GetSnapshot();

            ui32 advances = 0;
            auto onAdvance = [&](ui64 tablet, ui8 channel, const NBarriers::TCurrentBarrier& barrier) {
                UNIT_ASSERT_VALUES_EQUAL(tablet, 42);
                UNIT_ASSERT_VALUES_EQUAL(channel, 1);
                UNIT_ASSERT_VALUES_EQUAL(barrier.CollectStep, 100);
                ++advances;
            };
            view.UpdateGroupInfo(solo, onAdvance);
            UNIT_ASSERT_VALUES_EQUAL(advances, 1);
            TMaybe<NBarriers::TCurrentBarrier> soft, hard;
            before.GetBarrier(42, 1, soft, hard);
            UNIT_ASSERT(!soft && !ingress.IsQuorum(before.GetGroupInfo()));
            NBarriers::TMemViewSnap after = view.GetSnapshot();
            after.GetBarrier(42, 1, soft, hard);
            UNIT_ASSERT(soft && soft->CollectStep == 100 && ingress.IsQuorum(after.GetGroupInfo()));

            // Merge another sync with the pending command using the new generation.
            view.Update(pending, TMemRecBarrier(14, 200, TBarrierIngress::CreateFromRaw(0b000110000)));
            view.UpdateGroupInfo(makeInfo(3, {}), onAdvance);
            view.GetSnapshot().GetBarrier(42, 1, soft, hard);
            UNIT_ASSERT(soft && soft->CollectStep == 200);
            UNIT_ASSERT_VALUES_EQUAL(advances, 1);
            UNIT_ASSERT(ingress.IsQuorum(after.GetGroupInfo()));
        }

        Y_UNIT_TEST(Tree) {
            TWriter writer;
            NBarriers::TMemView memView(writer.GetCache0(), writer.Info, true, true);
            TMaybe<NBarriers::TCurrentBarrier> soft;
            TMaybe<NBarriers::TCurrentBarrier> hard;

            const ui64 tabletId = 893475;
            const ui32 channel = 4;

            writer.Write(memView, TKeyBarrier(tabletId, channel, 15, 1, false), 14, 100);
            writer.Write(memView, TKeyBarrier(tabletId, channel, 15, 2, false), 14, 200);
            memView.GetSnapshot().GetBarrier(tabletId, channel, soft, hard);
            UNIT_ASSERT(soft && *soft == NBarriers::TCurrentBarrier(15, 2, 14, 200));

            writer.Write(memView, TKeyBarrier(tabletId, channel, 15, 3, true), Max<ui32>(), Max<ui32>());
            memView.GetSnapshot().GetBarrier(tabletId, channel, soft, hard);
            UNIT_ASSERT(soft && soft->IsDead() && hard && hard->IsDead());
        }

        Y_UNIT_TEST(MemViewSnapshots) {
            TWriter writer;
            NBarriers::TMemView memView(writer.GetCache0(), writer.Info, true, true);

            const ui64 tabletId = 893475;
            const ui64 otherTabletId = 893476; // hashes to a different shard
            const ui32 channel = 4;
            const TKeyBarrier pendingSoft(otherTabletId, channel, 15, 2, false);

            writer.Write(memView, TKeyBarrier(tabletId, channel, 15, 1, true), 14, 100);
            writer.Write(memView, TKeyBarrier(otherTabletId, channel, 15, 1, false), 14, 100);
            memView.Update(pendingSoft, TMemRecBarrier(14, 200, TBarrierIngress(writer.GetCache0().Get())));
            const auto snap1 = memView.GetSnapshot();
            writer.Write(memView, TKeyBarrier(tabletId, channel, 15, 2, true), 14, 200);
            TMaybe<NBarriers::TMemViewSnap> snap2 = memView.GetSnapshot();

            // The new ingress reaches quorum together with the one in the captured shard.
            memView.Update(pendingSoft, TMemRecBarrier(14, 200, TBarrierIngress(writer.GetCache1().Get())));
            writer.Write(memView, TKeyBarrier(tabletId, channel, 15, 3, true), 14, 300);
            const auto snap3 = memView.GetSnapshot();

            const auto checkCutoffs = [&](const NBarriers::TMemViewSnap &snap, ui32 step, ui32 otherStep) {
                TMaybe<NBarriers::TCurrentBarrier> soft;
                TMaybe<NBarriers::TCurrentBarrier> hard;
                snap.GetBarrier(tabletId, channel, soft, hard);
                UNIT_ASSERT(soft.Empty() && hard);
                UNIT_ASSERT_VALUES_EQUAL(hard->CollectStep, step);
                snap.GetBarrier(otherTabletId, channel, soft, hard);
                UNIT_ASSERT(soft && hard.Empty());
                UNIT_ASSERT_VALUES_EQUAL(soft->CollectStep, otherStep);
            };
            checkCutoffs(snap1, 100, 100);
            checkCutoffs(*snap2, 200, 100);
            checkCutoffs(snap3, 300, 200);

            const TKeyLogoBlob blob(TLogoBlobID(tabletId, 14, 250, channel, 100, 0));
            const TMemRecLogoBlob blobMemRec;
            {
                const NGcOpt::TBarriersEssence essence2(*snap2, writer.GetGType());
                const NGcOpt::TBarriersEssence essence3(snap3, writer.GetGType());
                UNIT_ASSERT(essence2.Keep(blob, blobMemRec, {}, false, true).KeepData);
                UNIT_ASSERT(!essence3.Keep(blob, blobMemRec, {}, false, true).KeepData);
            }

            snap2.Clear();
            writer.Write(memView, TKeyBarrier(tabletId, channel, 15, 4, true), Max<ui32>(), Max<ui32>());
            checkCutoffs(snap1, 100, 100);
            checkCutoffs(snap3, 300, 200);

            TMaybe<NBarriers::TCurrentBarrier> soft;
            TMaybe<NBarriers::TCurrentBarrier> hard;
            memView.GetSnapshot().GetBarrier(tabletId, channel, soft, hard);
            UNIT_ASSERT(soft && soft->IsDead() && hard && hard->IsDead());
        }

        Y_UNIT_TEST_TWIN(CompleteTabletDeletion, dropBarriers) {
            TWriter writer;
            NBarriers::TMemView memView(writer.GetCache0(), writer.Info, true, dropBarriers);
            TMaybe<NBarriers::TCurrentBarrier> soft;
            TMaybe<NBarriers::TCurrentBarrier> hard;

            const ui64 tabletId = 893475;
            const ui64 otherTabletId = 893476;
            const ui32 channel = 4;
            const TKeyBarrier currentSoft(tabletId, channel, 15, 2, false);
            const TKeyBarrier oldSoft(tabletId, channel, 15, 1, false);
            const TKeyBarrier otherSoft(otherTabletId, channel, 15, 1, false);
            const TKeyLogoBlob blobBelow(TLogoBlobID(tabletId, 14, 150, channel, 100, 0));
            const TKeyLogoBlob blobAbove(TLogoBlobID(tabletId, 14, 250, channel, 100, 0));
            const TKeyLogoBlob blobOtherChannel(TLogoBlobID(tabletId, 1, 1, 0, 100, 0));
            const TMemRecLogoBlob blobMemRec;
            const TMemRecBarrier barrierMemRec;

            writer.Write(memView, oldSoft, 14, 100);
            writer.Write(memView, otherSoft, 14, 100);
            const auto initialSnap = memView.GetSnapshot();
            writer.Write(memView, currentSoft, 14, 200);
            const auto beforeDeletion = memView.GetSnapshot();

            memView.MarkTabletDeleted(tabletId);
            const auto snap = memView.GetSnapshot();

            UNIT_ASSERT(!initialSnap.IsTabletDeleted(tabletId));
            UNIT_ASSERT(!beforeDeletion.IsTabletDeleted(tabletId));

            {
                NGcOpt::TBarriersEssence essence(beforeDeletion, writer.GetGType());
                UNIT_ASSERT(essence.Keep(currentSoft, barrierMemRec, {}, false, true).KeepIndex);
                UNIT_ASSERT(!essence.Keep(oldSoft, barrierMemRec, {}, false, true).KeepIndex);
                UNIT_ASSERT(!essence.Keep(blobBelow, blobMemRec, {}, false, true).KeepIndex);
                UNIT_ASSERT(essence.Keep(blobAbove, blobMemRec, {}, false, true).KeepIndex);
                UNIT_ASSERT(essence.Keep(blobOtherChannel, blobMemRec, {}, false, true).KeepIndex);
                UNIT_ASSERT(essence.Keep(TKeyBlock(tabletId), TMemRecBlock(Max<ui32>()), {}, false, true).KeepIndex);
            }

            UNIT_ASSERT(snap.IsTabletDeleted(tabletId));
            snap.GetBarrier(tabletId, channel, soft, hard);
            UNIT_ASSERT(hard.Empty());
            if (dropBarriers) {
                UNIT_ASSERT(soft.Empty());
            } else {
                UNIT_ASSERT(soft && *soft == NBarriers::TCurrentBarrier(15, 2, 14, 200));
            }
            snap.GetBarrier(tabletId, 0, soft, hard);
            UNIT_ASSERT(soft.Empty() && hard.Empty());
            UNIT_ASSERT(!snap.IsTabletDeleted(otherTabletId));
            snap.GetBarrier(otherTabletId, channel, soft, hard);
            UNIT_ASSERT(soft && *soft == NBarriers::TCurrentBarrier(15, 1, 14, 100) && hard.Empty());

            NGcOpt::TBarriersEssence essence(snap, writer.GetGType());
            UNIT_ASSERT_VALUES_EQUAL(essence.Keep(currentSoft, barrierMemRec, {}, false, true).KeepIndex, !dropBarriers);
            UNIT_ASSERT(!essence.Keep(oldSoft, barrierMemRec, {}, false, true).KeepIndex);
            UNIT_ASSERT(!essence.Keep(blobBelow, blobMemRec, {}, false, true).KeepIndex);
            UNIT_ASSERT(!essence.Keep(blobAbove, blobMemRec, {}, false, true).KeepIndex);
            UNIT_ASSERT(!essence.Keep(blobOtherChannel, blobMemRec, {}, false, true).KeepIndex);
            UNIT_ASSERT(essence.Keep(TKeyBlock(tabletId), TMemRecBlock(Max<ui32>()), {}, false, true).KeepIndex);

            // blobs are still protected while garbage collection is not permitted yet
            UNIT_ASSERT(essence.Keep(blobBelow, blobMemRec, {}, false, false).KeepIndex);
            UNIT_ASSERT(essence.Keep(blobAbove, blobMemRec, {}, false, false).KeepIndex);
        }

        Y_UNIT_TEST_TWIN(MarkTabletsDeletedBulk, dropBarriers) {
            TWriter writer;
            NBarriers::TMemView memView(writer.GetCache0(), writer.Info, true, dropBarriers);
            TMaybe<NBarriers::TCurrentBarrier> soft;
            TMaybe<NBarriers::TCurrentBarrier> hard;

            const ui64 deletedTablet1 = 100;
            const ui64 deletedTablet2 = 200;
            const ui64 deletedTablet3 = 176;
            const ui64 aliveTablet = 242; // shares a shard with deletedTablet1 and deletedTablet3
            const ui32 channel = 4;
            const ui64 tabletIds[] = {deletedTablet1, deletedTablet2, deletedTablet3, aliveTablet};
            const THashSet<ui64> deletedTablets{deletedTablet1, deletedTablet2, deletedTablet3};

            for (ui64 tabletId : tabletIds) {
                writer.Write(memView, TKeyBarrier(tabletId, channel, 15, 1, false), 14, 100);
            }
            const auto beforeChannelDeletion = memView.GetSnapshot();
            writer.Write(memView, TKeyBarrier(deletedTablet1, channel, 15, 2, true), Max<ui32>(), Max<ui32>());
            const auto beforeTabletDeletion = memView.GetSnapshot();

            const TMemRecLogoBlob blobMemRec;
            const TKeyLogoBlob aliveBlobBelowBarrier(TLogoBlobID(aliveTablet, 14, 99, channel, 100, 0));
            const auto checkSnapshot = [&](const NBarriers::TMemViewSnap &snapshot, bool tabletsDeleted) {
                const NGcOpt::TBarriersEssence essence(snapshot, writer.GetGType());
                for (ui64 tabletId : tabletIds) {
                    const bool tabletDeleted = tabletsDeleted && tabletId != aliveTablet;
                    UNIT_ASSERT_VALUES_EQUAL(snapshot.IsTabletDeleted(tabletId), tabletDeleted);
                    snapshot.GetBarrier(tabletId, channel, soft, hard);
                    if (tabletDeleted && dropBarriers) {
                        UNIT_ASSERT(soft.Empty() && hard.Empty());
                    } else if (tabletId == deletedTablet1) {
                        UNIT_ASSERT(soft && soft->IsDead() && hard && hard->IsDead());
                    } else {
                        UNIT_ASSERT(soft && *soft == NBarriers::TCurrentBarrier(15, 1, 14, 100) && hard.Empty());
                    }
                    const TKeyLogoBlob blob(TLogoBlobID(tabletId, 20, 1, channel, 100, 0));
                    UNIT_ASSERT_VALUES_EQUAL(essence.Keep(blob, blobMemRec, {}, false, true).KeepIndex,
                        !tabletDeleted && tabletId != deletedTablet1);
                }
                UNIT_ASSERT(!essence.Keep(aliveBlobBelowBarrier, blobMemRec, {}, false, true).KeepData);
            };

            memView.MarkTabletsDeleted(deletedTablets);
            const auto afterTabletDeletion = memView.GetSnapshot();
            beforeChannelDeletion.GetBarrier(deletedTablet1, channel, soft, hard);
            UNIT_ASSERT(soft && *soft == NBarriers::TCurrentBarrier(15, 1, 14, 100) && hard.Empty());
            checkSnapshot(beforeTabletDeletion, false);
            checkSnapshot(afterTabletDeletion, true);

            memView.MarkTabletsDeleted(deletedTablets);
            checkSnapshot(memView.GetSnapshot(), true);
        }

        Y_UNIT_TEST_TWIN(LateBarrierAfterTabletDeletion, dropBarriers) {
            TWriter writer;
            NBarriers::TMemView memView(writer.GetCache0(), writer.Info, true, dropBarriers);
            TMaybe<NBarriers::TCurrentBarrier> soft;
            TMaybe<NBarriers::TCurrentBarrier> hard;

            const ui64 tabletId = 42;
            const ui32 hardChannel = 1;
            const ui32 softChannel = 2;

            memView.MarkTabletDeleted(tabletId);
            const auto beforeBarrier = memView.GetSnapshot();
            memView.MarkTabletDeleted(tabletId);
            writer.Write(memView, TKeyBarrier(tabletId, hardChannel, Max<ui32>(), Max<ui32>(), true),
                    Max<ui32>(), Max<ui32>());
            writer.Write(memView, TKeyBarrier(tabletId, softChannel, 1, 1, false), 1, 1);
            const auto afterBarrier = memView.GetSnapshot();

            UNIT_ASSERT(beforeBarrier.IsTabletDeleted(tabletId));
            for (ui32 channel : {hardChannel, softChannel}) {
                beforeBarrier.GetBarrier(tabletId, channel, soft, hard);
                UNIT_ASSERT(soft.Empty() && hard.Empty());
            }

            UNIT_ASSERT(afterBarrier.IsTabletDeleted(tabletId));
            afterBarrier.GetBarrier(tabletId, hardChannel, soft, hard);
            if (dropBarriers) {
                UNIT_ASSERT(soft.Empty() && hard.Empty());
            } else {
                UNIT_ASSERT(soft && soft->IsDead() && hard && hard->IsDead());
            }

            afterBarrier.GetBarrier(tabletId, softChannel, soft, hard);
            UNIT_ASSERT(hard.Empty());
            if (dropBarriers) {
                UNIT_ASSERT(soft.Empty());
            } else {
                UNIT_ASSERT(soft && *soft == NBarriers::TCurrentBarrier(1, 1, 1, 1));
            }
        }
    }

} // NKikimr
