#include "hulldb_compstrat_selector.h"
#include "hulldb_compstrat_emergency.h"
#include "hulldb_compstrat_explicit.h"
#include "hulldb_compstrat_ratio.h"
#include "hulldb_compstrat_ranks.h"
#include "hulldb_compstrat_space.h"
#include "hulldb_compstrat_squeeze.h"
#include <util/stream/null.h>
#include <ydb/core/blobstorage/vdisk/hulldb/test/testhull_index.h>
#include <ydb/core/blobstorage/vdisk/hulldb/base/hullds_ut.h>
#include <ydb/core/blobstorage/vdisk/hulldb/base/hullds_arena.h>
#include <ydb/core/blobstorage/vdisk/hulldb/base/blobstorage_blob.h>
#include <ydb/core/blobstorage/vdisk/ingress/blobstorage_ingress.h>
#include <ydb/core/blobstorage/vdisk/hulldb/generic/hullds_leveledssts.h>
#include <ydb/core/blobstorage/vdisk/hullop/blobstorage_buildslice.h>
#include <library/cpp/testing/unittest/registar.h>
#include <ydb/library/actors/testlib/test_runtime.h>

#define STR     Cnull

namespace NKikimr {

    Y_UNIT_TEST_SUITE(TBlobStorageCompStrat) {

        static constexpr ui64 ChunkSize = 128u << 20u;
        static constexpr ui32 HullCompLevel0MaxSstsAtOnce = 8u;
        static constexpr ui32 HullCompSortedPartsNum = 8u;
        static constexpr bool Level0UseDreg = true;
        using TStrategy = ::NKikimr::NHullComp::TStrategy<TKeyLogoBlob, TMemRecLogoBlob>;
        using TStrategyEmergency = ::NKikimr::NHullComp::TStrategyEmergency<TKeyLogoBlob, TMemRecLogoBlob>;
        using TStrategyExplicit = ::NKikimr::NHullComp::TStrategyExplicit<TKeyLogoBlob, TMemRecLogoBlob>;
        using TStrategyFreeSpace = ::NKikimr::NHullComp::TStrategyFreeSpace<TKeyLogoBlob, TMemRecLogoBlob>;
        using TStrategySqueeze = ::NKikimr::NHullComp::TStrategySqueeze<TKeyLogoBlob, TMemRecLogoBlob>;
        using TTask = ::NKikimr::NHullComp::TTask<TKeyLogoBlob, TMemRecLogoBlob>;
        using TUtils = ::NKikimr::NHullComp::TUtils<TKeyLogoBlob, TMemRecLogoBlob>;
        using TLeveledSstsIterator = TLeveledSsts<TKeyLogoBlob, TMemRecLogoBlob>::TIterator;

        void RunInActorContext(std::function<void()> callback) {
            class TRunner : public TActor<TRunner> {
                std::function<void()> Callback;

                STFUNC(Execute) {
                    Y_UNUSED(ev);
                    Callback();
                    PassAway();
                }

            public:
                explicit TRunner(std::function<void()> callback)
                    : TActor(&TRunner::Execute)
                    , Callback(std::move(callback))
                {}
            };

            TTestActorRuntimeBase runtime;
            runtime.Initialize();
            runtime.GetLogSettings(0)->Append(NKikimrServices::EServiceKikimr_MIN, NKikimrServices::EServiceKikimr_MAX,
                NKikimrServices::EServiceKikimr_Name);
            const auto actor = runtime.Register(new TRunner(std::move(callback)));
            runtime.Send(new IEventHandle(actor, {}, new TEvents::TEvWakeup));
        }

        template<class TKey, class TMemRec>
        NHullComp::EAction SelectInActorContext(NHullComp::TStrategy<TKey, TMemRec>& strategy) {
            NHullComp::EAction action = NHullComp::ActNothing;
            RunInActorContext([&] { action = strategy.Select(); });
            return action;
        }

        struct TPriorityTestEnv {
            TTestContexts Contexts;
            TIntrusivePtr<THullDs> Ds = MakeIntrusive<THullDs>(Contexts.GetHullCtx());
            NHullComp::TBoundariesConstPtr Boundaries = MakeIntrusive<NHullComp::TBoundaries>(ChunkSize,
                HullCompLevel0MaxSstsAtOnce, HullCompSortedPartsNum, Level0UseDreg);
            ui64 NextSstId = 1;

            TPriorityTestEnv() {
                auto arena = std::make_shared<TRopeArena>(&TRopeArenaBackend::Allocate);
                const auto &settings = Contexts.GetLevelIndexSettings();
                Ds->LogoBlobs = MakeIntrusive<TLogoBlobsDs>(settings, arena);
                Ds->Blocks = MakeIntrusive<TBlocksDs>(settings, arena);
                Ds->Barriers = MakeIntrusive<TBarriersDs>(settings, arena);
                Ds->LogoBlobs->LoadCompleted();
                Ds->Blocks->LoadCompleted();
                Ds->Barriers->LoadCompleted();
            }

            ui64 AddSst(ui32 level, ui32 chunks) {
                auto sst = MakeIntrusive<TLogoBlobsSst>(Contexts.GetVCtx());
                sst->AssignedSstId = NextSstId++;
                sst->AllChunks.resize(chunks, 1);
                TMemRecLogoBlob memRec;
                memRec.SetNoBlob();
                TTrackableVector<TLogoBlobsSst::TRec> index(TMemoryConsumer(Contexts.GetVCtx()->SstIndex));
                index.emplace_back(TKeyLogoBlob(TLogoBlobID(sst->AssignedSstId, 1, 1, 0, 1, 0)), memRec);
                sst->LoadLinearIndex(std::move(index));
                auto &slice = *Ds->LogoBlobs->CurSlice;
                if (level == 0) {
                    slice.Level0.Put(sst);
                } else {
                    while (slice.SortedLevels.size() < level) {
                        slice.SortedLevels.emplace_back(TKeyLogoBlob());
                    }
                    slice.SortedLevels[level - 1].Put(sst);
                }
                return sst->AssignedSstId;
            }

            NHullComp::TLevelRanks GetRanks() const {
                auto snap = Ds->LogoBlobs->GetIndexSnapshot();
                return NHullComp::TLevelRanks(*Boundaries, snap.SliceSnap);
            }

            void UpdateRankSensors() const {
                auto snap = Ds->GetIndexSnapshot();
                NHullComp::TSelectorParams params = {Boundaries, 1.0, TInstant::Zero(), {}};
                TTask task;
                TStrategy strategy(snap.HullCtx, params, std::move(snap.LogoBlobsSnap),
                    snap.BarriersSnap.GetMemViewSnap(), &task, false);
            }

            void CheckRankSensors(const TString &db, ui64 rank0, ui64 rank1to16, ui64 rank17plus) const {
                auto lsm = Ds->HullCtx->VCtx->VDiskCounters.Regular->FindSubgroup("subsystem", "lsmhull");
                UNIT_ASSERT(lsm);
                auto counters = lsm->FindSubgroup("hull_db", db);
                UNIT_ASSERT(counters);
                for (const auto &[name, expected] : {std::make_pair("Rank0", rank0),
                        std::make_pair("Rank1_16", rank1to16), std::make_pair("Rank17_", rank17plus)}) {
                    auto counter = counters->FindCounter(name);
                    UNIT_ASSERT_C(counter, name);
                    UNIT_ASSERT_VALUES_EQUAL_C(counter->Val(), expected, name);
                }
            }

            NHullComp::EAction Select(TTask &task, THashSet<ui64> tablesToCompact = {}, bool emergencyMode = false) {
                auto snap = Ds->GetIndexSnapshot();
                NHullComp::TSelectorParams params = {Boundaries, 1.0, TInstant::Zero(), {}};
                params.EmergencyMode = emergencyMode;
                if (!tablesToCompact.empty()) {
                    params.FullCompactionAttrs.emplace(1, TInstant::Zero(), std::move(tablesToCompact));
                }
                TStrategy strategy(snap.HullCtx, params, std::move(snap.LogoBlobsSnap), snap.BarriersSnap.GetMemViewSnap(),
                    &task, false);
                return SelectInActorContext(strategy);
            }
        };

        Y_UNIT_TEST(EmptyLevelRanks) {
            TPriorityTestEnv env;
            const auto ranks = env.GetRanks();
            UNIT_ASSERT_VALUES_EQUAL(ranks.Ranks.size(), 2);
            UNIT_ASSERT_VALUES_EQUAL(ranks.GetMaxRank(), 0.0);
            UNIT_ASSERT_VALUES_EQUAL(ranks.FreePartiallySortedLevelsNum, 16);
            UNIT_ASSERT_VALUES_EQUAL(ranks.VirtualLevelToCompact, 0);
        }

        Y_UNIT_TEST(LevelRanksUseChunksAndAllLevels) {
            TPriorityTestEnv env;
            env.AddSst(0, 8);
            env.AddSst(1, 100); // Partially sorted rank depends on occupied levels, not chunks.
            env.AddSst(17, 192);
            env.AddSst(18, 1024);
            const auto ranks = env.GetRanks();
            UNIT_ASSERT_VALUES_EQUAL(ranks.Ranks.size(), 4);
            UNIT_ASSERT_VALUES_EQUAL(ranks.Ranks[0], 0.5);
            UNIT_ASSERT_VALUES_EQUAL(ranks.Ranks[1], 1.0 / 16);
            UNIT_ASSERT_VALUES_EQUAL(ranks.Ranks[2], 1.5);
            UNIT_ASSERT_VALUES_EQUAL(ranks.Ranks[3], 2.0);
            UNIT_ASSERT_VALUES_EQUAL(ranks.GetMaxRank(), 2.0);
            UNIT_ASSERT_VALUES_EQUAL(ranks.VirtualLevelToCompact, 3);
        }

        Y_UNIT_TEST(FullPartiallySortedLevelsRank) {
            TPriorityTestEnv env;
            for (ui32 level = 1; level <= 16; ++level) {
                env.AddSst(level, 1);
            }
            const auto ranks = env.GetRanks();
            UNIT_ASSERT_VALUES_EQUAL(ranks.FreePartiallySortedLevelsNum, 0);
            UNIT_ASSERT_VALUES_EQUAL(ranks.GetMaxRank(), 1000000.0);
            UNIT_ASSERT_VALUES_EQUAL(ranks.VirtualLevelToCompact, 1);
            env.UpdateRankSensors();
            env.CheckRankSensors("LogoBlobs", 0, 100000000, 0);
        }

        Y_UNIT_TEST(RankSensorsTrackMaxAndReset) {
            TPriorityTestEnv env;
            env.AddSst(0, 8);
            env.AddSst(1, 1);
            env.AddSst(17, 192);
            env.AddSst(18, 1024);
            env.AddSst(19, 2048); // Rank17_ is the maximum, not the last level's rank.
            env.GetRanks();
            env.CheckRankSensors("LogoBlobs", 0, 0, 0); // Rank calculation alone does not publish sensors.
            env.UpdateRankSensors();
            env.CheckRankSensors("LogoBlobs", 50, 6, 200);

            env.Ds->LogoBlobs->CurSlice->SortedLevels.clear();
            env.GetRanks();
            env.CheckRankSensors("LogoBlobs", 50, 6, 200);
            env.UpdateRankSensors();
            env.CheckRankSensors("LogoBlobs", 50, 0, 0);
        }

        Y_UNIT_TEST(StrategyConstructorReportsRanksForEachDatabase) {
            TPriorityTestEnv env;
            env.AddSst(0, 8);
            auto blocksSst = MakeIntrusive<TBlocksSst>(env.Contexts.GetVCtx());
            blocksSst->AllChunks.resize(32, 1);
            env.Ds->Blocks->CurSlice->Level0.Put(blocksSst);
            auto barriersSst = MakeIntrusive<TBarriersSst>(env.Contexts.GetVCtx());
            barriersSst->AllChunks.resize(4, 1);
            env.Ds->Barriers->CurSlice->Level0.Put(barriersSst);
            NHullComp::TSelectorParams params = {env.Boundaries, 1.0, TInstant::Zero(), {}};

            // Construction alone publishes gauges; Select() has not run yet.
            {
                auto snap = env.Ds->GetIndexSnapshot();
                TTask task;
                TStrategy strategy(snap.HullCtx, params, std::move(snap.LogoBlobsSnap),
                    snap.BarriersSnap.GetMemViewSnap(), &task, false);
                UNIT_ASSERT_VALUES_EQUAL(task.Priority.MaxRank, 0.5);
                env.CheckRankSensors("LogoBlobs", 50, 0, 0);
                env.CheckRankSensors("Blocks", 0, 0, 0);
                env.CheckRankSensors("Barriers", 0, 0, 0);
            }
            {
                NHullComp::TTask<TKeyBlock, TMemRecBlock> task;
                NHullComp::TStrategy<TKeyBlock, TMemRecBlock> strategy(env.Ds->HullCtx, params,
                    env.Ds->Blocks->GetSliceSnapshot(), std::nullopt, &task, false);
                UNIT_ASSERT_VALUES_EQUAL(task.Priority.MaxRank, 2.0);
                env.CheckRankSensors("Blocks", 200, 0, 0);
                env.CheckRankSensors("LogoBlobs", 50, 0, 0);
            }
            {
                NHullComp::TTask<TKeyBarrier, TMemRecBarrier> task;
                NHullComp::TStrategy<TKeyBarrier, TMemRecBarrier> strategy(env.Ds->HullCtx, params,
                    env.Ds->Barriers->GetSliceSnapshot(), std::nullopt, &task, false);
                UNIT_ASSERT_VALUES_EQUAL(task.Priority.MaxRank, 0.25);
                env.CheckRankSensors("Barriers", 25, 0, 0);
                env.CheckRankSensors("Blocks", 200, 0, 0);
                env.CheckRankSensors("LogoBlobs", 50, 0, 0);
            }
        }

        Y_UNIT_TEST(MetadataSelectionDoesNotPinFreshIndexes) {
            TPriorityTestEnv env;
            const auto indexBytes = env.Contexts.GetVCtx()->FreshIndex.GetCounter();
            const NHullComp::TSelectorParams params = {env.Boundaries, 1.0, TInstant::Zero(), {}};
            TTestActorRuntimeBase runtime;
            runtime.Initialize();
            runtime.GetLogSettings(0)->Append(NKikimrServices::EServiceKikimr_MIN, NKikimrServices::EServiceKikimr_MAX,
                NKikimrServices::EServiceKikimr_Name);
            const auto recipient = runtime.AllocateEdgeActor();
            auto check = [&]<class TKey, class TMemRec>(auto& index, const TKey& key, const TMemRec& memRec) {
                const i64 beforeWrites = indexBytes->Val();
                index.PutToFresh(1, key, memRec);
                std::unique_ptr<IActor> selector(NHullComp::CreateSelectorActor(false, *env.Ds, index, params,
                    recipient, std::make_unique<NHullComp::TTask<TKey, TMemRec>>(), false));

                env.Contexts.RetireFresh(index);

                UNIT_ASSERT_VALUES_EQUAL(indexBytes->Val(), beforeWrites);
                runtime.Register(selector.release());
                const auto selected = runtime.GrabEdgeEvent<NHullComp::TSelected<TKey, TMemRec>>(recipient);
                const auto action = selected->Get()->Action;
                UNIT_ASSERT_C(action == NHullComp::ActNothing, NHullComp::ActionToStr(action));
            };
            check(*env.Ds->Blocks, TKeyBlock(1), TMemRecBlock(1));
            check(*env.Ds->Barriers, TKeyBarrier(1, 0, 1, 1, true), TMemRecBarrier(1, 1, TBarrierIngress()));
        }

        Y_UNIT_TEST(RankSensorsUpdatedBeforePromotion) {
            TPriorityTestEnv env;
            env.AddSst(17, 192);
            env.Ds->LogoBlobs->CurSlice->SortedLevels.emplace_back(TKeyLogoBlob());
            TTask task;
            UNIT_ASSERT(env.Select(task) == NHullComp::ActMoveSsts);
            UNIT_ASSERT(task.SelectStrategy == NHullComp::ESelectStrategy::PromoteSsts);
            UNIT_ASSERT_VALUES_EQUAL(task.Priority.MaxRank, 1.5);
            env.CheckRankSensors("LogoBlobs", 0, 0, 150);
        }

        Y_UNIT_TEST(LevelRanksRespectSnapshotBoundary) {
            TPriorityTestEnv env;
            env.AddSst(0, 8);
            auto snap = env.Ds->LogoBlobs->GetIndexSnapshot();
            env.AddSst(0, 16);
            const NHullComp::TLevelRanks oldRanks(*env.Boundaries, snap.SliceSnap);
            UNIT_ASSERT_VALUES_EQUAL(oldRanks.Ranks[0], 0.5);
            UNIT_ASSERT_VALUES_EQUAL(env.GetRanks().Ranks[0], 1.5);
        }

        Y_UNIT_TEST(ExplicitCompactionPriorityTracksBacklog) {
            TPriorityTestEnv env;
            const ui64 explicitSst = env.AddSst(0, 1);
            TTask task;
            for (const double previousPriority : {0.0, 100.0}) {
                task.Priority.MaxRank = previousPriority;
                UNIT_ASSERT(env.Select(task, {explicitSst}) == NHullComp::ActCompactSsts);
                UNIT_ASSERT(task.SelectStrategy == NHullComp::ESelectStrategy::Explicit);
                UNIT_ASSERT_VALUES_EQUAL(task.Priority.MaxRank, 1.0 / 16);
            }

            // The same explicit request is selected again while unrelated SSTs accumulate.
            env.AddSst(0, 32);
            UNIT_ASSERT(env.Select(task, {explicitSst}) == NHullComp::ActCompactSsts);
            UNIT_ASSERT(task.SelectStrategy == NHullComp::ESelectStrategy::Explicit);
            UNIT_ASSERT_VALUES_EQUAL(task.Priority.MaxRank, 33.0 / 16);
            UNIT_ASSERT_VALUES_EQUAL(task.CompactSsts.CompactionChains.size(), 1);
            UNIT_ASSERT_VALUES_EQUAL(task.CompactSsts.CompactionChains.front()->Segments.front()->AssignedSstId,
                explicitSst);
            UNIT_ASSERT(!task.FullCompactionInfo.second);

            // Pressure on a different level must also raise the explicit request's priority.
            env.AddSst(17, 512);
            UNIT_ASSERT(env.Select(task, {explicitSst}) == NHullComp::ActCompactSsts);
            UNIT_ASSERT(task.SelectStrategy == NHullComp::ESelectStrategy::Explicit);
            UNIT_ASSERT_VALUES_EQUAL(task.Priority.MaxRank, 4.0);

            // Refresh emergency mode independently of the selected explicit strategy.
            for (const bool emergencyMode : {true, false, true}) {
                UNIT_ASSERT(env.Select(task, {explicitSst}, emergencyMode) == NHullComp::ActCompactSsts);
                UNIT_ASSERT_VALUES_EQUAL(task.Priority.EmergencyMode, emergencyMode);
                UNIT_ASSERT_VALUES_EQUAL(task.Priority.MaxRank, 4.0);
            }

            task.Clear();
            UNIT_ASSERT_VALUES_EQUAL(task.Priority.MaxRank, 0.0);
            UNIT_ASSERT(!task.Priority.EmergencyMode);
        }

        Y_UNIT_TEST(BalanceCompactionUsesCalculatedRanks) {
            TPriorityTestEnv env;
            env.AddSst(0, 16);
            TTask task;
            UNIT_ASSERT(env.Select(task) == NHullComp::ActCompactSsts);
            UNIT_ASSERT(task.SelectStrategy == NHullComp::ESelectStrategy::BalanceLevel);
            UNIT_ASSERT_VALUES_EQUAL(task.Priority.MaxRank, 1.0);
            UNIT_ASSERT_VALUES_EQUAL(task.CompactSsts.TargetLevel, 1);
        }


        Y_UNIT_TEST(Test1) {
            STR << "Building LevelIndex\n";
            TIntrusivePtr<THullDs> ds = NTest::GenerateDs_17Level_Logs();
            STR << "Taking Snapshot\n";
            auto snap = ds->GetIndexSnapshot();


            // calculate storage ratio
            TIntrusivePtr<TBarriersSnapshot::TBarriersEssence> barriersEssence =
                snap.BarriersSnap.CreateEssence(snap.HullCtx);
            RunInActorContext([&] {
                NHullComp::TStrategyStorageRatio<TKeyLogoBlob, TMemRecLogoBlob>
                    (snap.HullCtx, snap.LogoBlobsSnap, std::move(barriersEssence), true).Work();
            });

            snap.LogoBlobsSnap.Output(STR);
            STR << "\n";


            STR << "Building Boundaries\n";
            NHullComp::TBoundariesConstPtr boundaries(new NHullComp::TBoundaries(ChunkSize,
                        HullCompLevel0MaxSstsAtOnce, HullCompSortedPartsNum, Level0UseDreg));

            STR << "Selecting Strategy\n";
            TTask task;
            NHullComp::TSelectorParams params = {boundaries, 1.0, TInstant::Seconds(0), {}};
            TStrategy strategy(snap.HullCtx, params, std::move(snap.LogoBlobsSnap), snap.BarriersSnap.GetMemViewSnap(),
                    &task, true);
            auto action = SelectInActorContext(strategy);
            STR << "action = " << NHullComp::ActionToStr(action) << "\n";
        }

        struct TSynthHull {
            TTestContexts Ctx;
            std::shared_ptr<TRopeArena> Arena;
            TIntrusivePtr<THullDs> Ds;
            NHullComp::TBoundariesConstPtr Boundaries;

            TSynthHull(ui32 nSortedLevels, ui32 chunkSize = ChunkSize)
                : Ctx(chunkSize)
                , Arena(std::make_shared<TRopeArena>(&TRopeArenaBackend::Allocate))
                , Ds(MakeIntrusive<THullDs>(Ctx.GetHullCtx()))
                , Boundaries(new NHullComp::TBoundaries(chunkSize,
                    HullCompLevel0MaxSstsAtOnce, HullCompSortedPartsNum, Level0UseDreg))
            {
                Ds->LogoBlobs = MakeIntrusive<TLogoBlobsDs>(Ctx.GetLevelIndexSettings(), Arena);
                for (ui32 i = 0; i < nSortedLevels; ++i) {
                    Ds->LogoBlobs->CurSlice->SortedLevels.push_back(
                        TSortedLevel<TKeyLogoBlob, TMemRecLogoBlob>(TKeyLogoBlob()));
                }
                Ds->Blocks = MakeIntrusive<TBlocksDs>(Ctx.GetLevelIndexSettings(), Arena);
                Ds->Barriers = MakeIntrusive<TBarriersDs>(Ctx.GetLevelIndexSettings(), Arena);
                Ds->LogoBlobs->LoadCompleted();
                Ds->Blocks->LoadCompleted();
                Ds->Barriers->LoadCompleted();
            }

            TLogoBlobsSstPtr MakeSst(ui64 tabletId, ui32 firstStep, ui32 lastStep, ui32 chunkIdx,
                    ui32 inplacedSize, NHullComp::TSstRatioPtr ratio)
            {
                auto sst = MakeIntrusive<TLogoBlobsSst>(Ctx.GetVCtx());
                TTrackableVector<TLogoBlobsSst::TRec> index(TMemoryConsumer(Ctx.GetVCtx()->SstIndex));
                for (ui32 step = firstStep; step <= lastStep; ++step) {
                    TLogoBlobID id(tabletId, 1, step, 0, 1, 0, 1);
                    TMemRecLogoBlob memRec;
                    memRec.SetDiskBlob(TDiskPart(chunkIdx, 0, inplacedSize));
                    index.emplace_back(TKeyLogoBlob(id), memRec);
                }
                sst->LoadLinearIndex(std::move(index));
                sst->AllChunks.push_back(chunkIdx);
                sst->Info.Chunks = 1;
                sst->Info.Items = lastStep - firstStep + 1;
                sst->Info.InplaceDataTotalSize = ui64(inplacedSize) * sst->Info.Items;
                sst->Info.FirstLsn = 1;
                sst->Info.LastLsn = 1;
                if (ratio) {
                    sst->StorageRatio.Set(ratio, TInstant::Zero());
                }
                return sst;
            }

            static NHullComp::TSstRatioPtr KeepRatio(ui64 keepBytes) {
                auto ratio = MakeIntrusive<NHullComp::TSstRatio>();
                ratio->IndexItemsTotal = 1;
                ratio->IndexItemsKeep = 1;
                ratio->InplacedDataTotal = keepBytes;
                ratio->InplacedDataKeep = keepBytes;
                return ratio;
            }

            void PutLevel(ui32 levelIdx, TLogoBlobsSstPtr sst) {
                Ds->LogoBlobs->CurSlice->SortedLevels[levelIdx].Put(sst);
            }

            void PutL0(TLogoBlobsSstPtr sst) {
                Ds->LogoBlobs->CurSlice->Level0.Put(sst);
            }

            ui32 LastLevelIdx() const {
                return Ds->LogoBlobs->CurSlice->SortedLevels.size() - 1;
            }

            ui32 LastPhysicalLevel() const {
                return LastLevelIdx() + 1;
            }
        };

        ui32 CountSstsToDelete(const TTask &task) {
            ui32 n = 0;
            TLeveledSstsIterator it(&task.GetSstsToDelete());
            it.SeekToFirst();
            while (it.Valid()) {
                ++n;
                it.Next();
            }
            return n;
        }

        void AssertAction(NHullComp::EAction actual, NHullComp::EAction expected) {
            UNIT_ASSERT_VALUES_EQUAL(TString(NHullComp::ActionToStr(actual)),
                TString(NHullComp::ActionToStr(expected)));
        }

        void AssertStrategy(NHullComp::ESelectStrategy actual, NHullComp::ESelectStrategy expected) {
            UNIT_ASSERT_VALUES_EQUAL(ui32(actual), ui32(expected));
        }

        // Three ssts on one level, each needing about half a chunk of output: one fits a
        // budget of one chunk, all three fit two, and none fits zero.
        struct TExplicitFixture {
            TSynthHull Hull{17};
            THashSet<ui64> Requested;

            TExplicitFixture() {
                const ui64 keep = Hull.Ctx.GetHullCtx()->ChunkSize / 2;
                for (ui32 i = 0; i < 3; ++i) {
                    auto sst = Hull.MakeSst(1, i + 1, i + 1, 10 + i, 100, Hull.KeepRatio(keep));
                    sst->AssignedSstId = 100 + i;
                    Requested.insert(sst->AssignedSstId);
                    Hull.PutLevel(Hull.LastLevelIdx(), sst);
                }
            }

            NHullComp::TSelectorParams Params(ui32 budget, const THashSet<ui64>& ids) const {
                NHullComp::TSelectorParams params = {Hull.Boundaries, 1.0, TInstant::Seconds(0),
                    NHullComp::TFullCompactionAttrs(1, TInstant::Seconds(0), ids)};
                params.FreeChunksBudget = budget;
                return params;
            }
        };

        // An explicit request bigger than the output this VDisk may allocate is cut down to
        // what fits instead of being started and failing its reservation.
        Y_UNIT_TEST(ExplicitTrimsRequestToFreeChunksBudget) {
            TExplicitFixture f;
            auto snap = f.Hull.Ds->GetIndexSnapshot();
            auto params = f.Params(1, f.Requested);

            TTask task;
            task.FullCompactionInfo.first = params.FullCompactionAttrs;
            TStrategyExplicit explicitStrategy(snap.HullCtx, params, snap.LogoBlobsSnap, &task);

            AssertAction(explicitStrategy.Select(), NHullComp::ActCompactSsts);
            AssertStrategy(task.SelectStrategy, NHullComp::ESelectStrategy::Explicit);
            UNIT_ASSERT_VALUES_EQUAL(CountSstsToDelete(task), 1u);
            UNIT_ASSERT_VALUES_EQUAL(task.CompactSsts.TargetLevel, f.Hull.LastPhysicalLevel());
            // The rest of the request is still outstanding.
            UNIT_ASSERT(!task.FullCompactionInfo.second);
        }

        Y_UNIT_TEST(ExplicitTakesEverythingThatFitsTheBudget) {
            TExplicitFixture f;
            auto snap = f.Hull.Ds->GetIndexSnapshot();
            auto params = f.Params(2, f.Requested);

            TTask task;
            task.FullCompactionInfo.first = params.FullCompactionAttrs;
            TStrategyExplicit explicitStrategy(snap.HullCtx, params, snap.LogoBlobsSnap, &task);

            AssertAction(explicitStrategy.Select(), NHullComp::ActCompactSsts);
            AssertStrategy(task.SelectStrategy, NHullComp::ESelectStrategy::Explicit);
            UNIT_ASSERT_VALUES_EQUAL(CountSstsToDelete(task), 3u);
        }

        // No budget reported yet: the request is taken whole, as before.
        Y_UNIT_TEST(ExplicitIgnoresAnUnboundedBudget) {
            TExplicitFixture f;
            auto snap = f.Hull.Ds->GetIndexSnapshot();
            auto params = f.Params(Max<ui32>(), f.Requested);

            TTask task;
            task.FullCompactionInfo.first = params.FullCompactionAttrs;
            TStrategyExplicit explicitStrategy(snap.HullCtx, params, snap.LogoBlobsSnap, &task);

            AssertAction(explicitStrategy.Select(), NHullComp::ActCompactSsts);
            AssertStrategy(task.SelectStrategy, NHullComp::ESelectStrategy::Explicit);
            UNIT_ASSERT_VALUES_EQUAL(CountSstsToDelete(task), 3u);
        }

        // Not even one sst fits: yield so a budgeted emergency compaction can reclaim
        // something, and keep the request pending rather than reporting it finished.
        Y_UNIT_TEST(ExplicitYieldsWhenNothingFitsAndStaysPending) {
            TExplicitFixture f;
            auto snap = f.Hull.Ds->GetIndexSnapshot();
            auto params = f.Params(0, f.Requested);

            TTask task;
            task.FullCompactionInfo.first = params.FullCompactionAttrs;
            TStrategyExplicit explicitStrategy(snap.HullCtx, params, snap.LogoBlobsSnap, &task);

            AssertAction(explicitStrategy.Select(), NHullComp::ActNothing);
            AssertStrategy(task.SelectStrategy, NHullComp::ESelectStrategy::None);
            UNIT_ASSERT(!task.FullCompactionInfo.second);
        }

        // The requested ssts are gone from the index, so the request really is done -- a
        // tight budget must not be confused with this case.
        Y_UNIT_TEST(ExplicitReportsDoneWhenRequestedSstsAreGone) {
            TExplicitFixture f;
            auto snap = f.Hull.Ds->GetIndexSnapshot();
            auto params = f.Params(0, THashSet<ui64>{999});

            TTask task;
            task.FullCompactionInfo.first = params.FullCompactionAttrs;
            TStrategyExplicit explicitStrategy(snap.HullCtx, params, snap.LogoBlobsSnap, &task);

            AssertAction(explicitStrategy.Select(), NHullComp::ActNothing);
            AssertStrategy(task.SelectStrategy, NHullComp::ESelectStrategy::None);
            UNIT_ASSERT(task.FullCompactionInfo.second);
        }

        Y_UNIT_TEST(EmergencyPacksTwoSparseSstsOnLastLevel) {
            TSynthHull hull(17);
            const ui64 keep = hull.Ctx.GetHullCtx()->ChunkSize / 3;
            hull.PutLevel(hull.LastLevelIdx(), hull.MakeSst(1, 1, 1, 10, 100, hull.KeepRatio(keep)));
            hull.PutLevel(hull.LastLevelIdx(), hull.MakeSst(1, 2, 2, 11, 100, hull.KeepRatio(keep)));

            auto snap = hull.Ds->GetIndexSnapshot();
            TTask task;
            NHullComp::TSelectorParams params = {hull.Boundaries, 1.0, TInstant::Seconds(0), {}};
            params.FreeChunksBudget = 1;
            params.EmergencyMode = true;

            TStrategyEmergency emergency(snap.HullCtx, params, snap.LogoBlobsSnap, &task);
            AssertAction(emergency.Select(), NHullComp::ActCompactSsts);
            AssertStrategy(task.SelectStrategy, NHullComp::ESelectStrategy::Emergency);
            UNIT_ASSERT_VALUES_EQUAL(task.CompactSsts.TargetLevel, hull.LastPhysicalLevel());
            UNIT_ASSERT_VALUES_EQUAL(CountSstsToDelete(task), 2u);
        }

        Y_UNIT_TEST(EmergencyFullSelectPacksTwoSparseSsts) {
            TSynthHull hull(17);
            const ui64 keep = hull.Ctx.GetHullCtx()->ChunkSize / 3;
            hull.PutLevel(hull.LastLevelIdx(), hull.MakeSst(1, 1, 1, 10, 100, hull.KeepRatio(keep)));
            hull.PutLevel(hull.LastLevelIdx(), hull.MakeSst(1, 2, 2, 11, 100, hull.KeepRatio(keep)));

            auto snap = hull.Ds->GetIndexSnapshot();
            TTask task;
            NHullComp::TSelectorParams params = {hull.Boundaries, 1.0, TInstant::Seconds(0), {}};
            params.FreeChunksBudget = 1;
            params.EmergencyMode = true;
            TStrategy strategy(snap.HullCtx, params, std::move(snap.LogoBlobsSnap), snap.BarriersSnap.GetMemViewSnap(),
                    &task, true);
            AssertAction(SelectInActorContext(strategy), NHullComp::ActCompactSsts);
            AssertStrategy(task.SelectStrategy, NHullComp::ESelectStrategy::Emergency);
            UNIT_ASSERT_VALUES_EQUAL(task.Priority.MaxRank, 2.0 / 128);
            UNIT_ASSERT(task.Priority.EmergencyMode);
            UNIT_ASSERT_VALUES_EQUAL(task.CompactSsts.TargetLevel, hull.LastPhysicalLevel());
            UNIT_ASSERT_VALUES_EQUAL(CountSstsToDelete(task), 2u);
        }

        Y_UNIT_TEST(EmergencyDoesNotPackTwoFullSstsUnderTinyBudget) {
            TSynthHull hull(17);
            const ui64 keep = hull.Ctx.GetHullCtx()->ChunkSize;
            hull.PutLevel(hull.LastLevelIdx(), hull.MakeSst(1, 1, 1, 10, 100, hull.KeepRatio(keep)));
            hull.PutLevel(hull.LastLevelIdx(), hull.MakeSst(1, 2, 2, 11, 100, hull.KeepRatio(keep)));

            auto snap = hull.Ds->GetIndexSnapshot();
            TTask task;
            NHullComp::TSelectorParams params = {hull.Boundaries, 1.0, TInstant::Seconds(0), {}};
            params.FreeChunksBudget = 1;
            params.EmergencyMode = true;
            TStrategyEmergency emergency(snap.HullCtx, params, snap.LogoBlobsSnap, &task);
            AssertAction(emergency.Select(), NHullComp::ActNothing);
            AssertStrategy(task.SelectStrategy, NHullComp::ESelectStrategy::None);
        }

        Y_UNIT_TEST(EmergencySkipsWideCrossLevelAndPacksLastLevel) {
            TSynthHull hull(17);
            const ui64 keep = hull.Ctx.GetHullCtx()->ChunkSize / 3;
            // Wide SST on the previous level overlaps every SST on the last level.
            hull.PutLevel(hull.LastLevelIdx() - 1, hull.MakeSst(1, 1, 100, 9, 100, hull.KeepRatio(keep)));
            for (ui32 i = 0; i < 10; ++i) {
                const ui32 step = i + 1;
                hull.PutLevel(hull.LastLevelIdx(), hull.MakeSst(1, step, step, 20 + i, 100, hull.KeepRatio(keep)));
            }

            auto snap = hull.Ds->GetIndexSnapshot();
            TTask task;
            NHullComp::TSelectorParams params = {hull.Boundaries, 1.0, TInstant::Seconds(0), {}};
            params.FreeChunksBudget = 2;
            params.EmergencyMode = true;
            TStrategyEmergency emergency(snap.HullCtx, params, snap.LogoBlobsSnap, &task);
            AssertAction(emergency.Select(), NHullComp::ActCompactSsts);
            AssertStrategy(task.SelectStrategy, NHullComp::ESelectStrategy::Emergency);
            UNIT_ASSERT_VALUES_EQUAL(task.CompactSsts.TargetLevel, hull.LastPhysicalLevel());
            UNIT_ASSERT(CountSstsToDelete(task) >= 2);
            UNIT_ASSERT(CountSstsToDelete(task) <= 8);
        }

        Y_UNIT_TEST(BalanceStillSelectedWhenSpaceIsPlenty) {
            TSynthHull hull(17);
            for (ui32 i = 0; i < 20; ++i) {
                hull.PutL0(hull.MakeSst(1, i + 1, i + 1, 100 + i, 100, hull.KeepRatio(hull.Ctx.GetHullCtx()->ChunkSize)));
            }

            auto snap = hull.Ds->GetIndexSnapshot();
            TTask task;
            NHullComp::TSelectorParams params = {hull.Boundaries, 1.0, TInstant::Seconds(0), {}};
            params.FreeChunksBudget = Max<ui32>();
            params.EmergencyMode = false;
            TStrategy strategy(snap.HullCtx, params, std::move(snap.LogoBlobsSnap), snap.BarriersSnap.GetMemViewSnap(),
                    &task, true);
            AssertAction(SelectInActorContext(strategy), NHullComp::ActCompactSsts);
            AssertStrategy(task.SelectStrategy, NHullComp::ESelectStrategy::BalanceLevel);
        }

        Y_UNIT_TEST(DelSstWinsOverEmergencyForFullyDeadSst) {
            TSynthHull hull(17);
            auto deadRatio = hull.KeepRatio(0);
            deadRatio->IndexItemsTotal = 1;
            deadRatio->IndexItemsKeep = 0;
            deadRatio->InplacedDataTotal = 100;
            deadRatio->InplacedDataKeep = 0;
            auto deadSst = hull.MakeSst(1, 1, 1, 10, 100, deadRatio);
            // Stamp the ratio as freshly calculated so TStrategyStorageRatio keeps it.
            deadSst->StorageRatio.Set(deadRatio, TAppData::TimeProvider->Now());
            hull.PutLevel(hull.LastLevelIdx(), deadSst);

            auto snap = hull.Ds->GetIndexSnapshot();
            TTask task;
            NHullComp::TSelectorParams params = {hull.Boundaries, 1.0, TInstant::Seconds(0), {}};
            params.FreeChunksBudget = 1;
            params.EmergencyMode = true;
            TStrategy strategy(snap.HullCtx, params, std::move(snap.LogoBlobsSnap), snap.BarriersSnap.GetMemViewSnap(),
                    &task, true);
            AssertAction(SelectInActorContext(strategy), NHullComp::ActDeleteSsts);
            AssertStrategy(task.SelectStrategy, NHullComp::ESelectStrategy::DelSst);
        }

        Y_UNIT_TEST(LogoBlobSelectionReleasesFreshBeforeScanningDeletableSst) {
            TSynthHull hull(1);
            auto& index = *hull.Ds->LogoBlobs;
            const auto bytes = hull.Ctx.GetVCtx()->FreshIndex.GetCounter();
            const i64 beforeWrites = bytes->Val();
            index.PutToFresh(1, TKeyLogoBlob(TLogoBlobID(2, 1, 1, 0, 1, 0)), TMemRecLogoBlob());
            const auto now = TAppData::TimeProvider->Now();
            auto ratio = MakeIntrusive<NHullComp::TSstRatio>(now);
            ratio->IndexItemsTotal = 128;
            auto sst = hull.MakeSst(1, 1, 128, 10, 100, ratio);
            sst->StorageRatio.Set(ratio, now);
            hull.PutLevel(0, sst);

            RunInActorContext([&] {
                bool retired = false;
                NHullComp::TCompactionYield yield(TDuration::Zero(), [&] {
                    if (!retired) {
                        hull.Ctx.RetireFresh(index);
                        UNIT_ASSERT_VALUES_EQUAL(bytes->Val(), beforeWrites);
                        retired = true;
                    }
                });
                TTask task;
                NHullComp::TSelectorParams params = {hull.Boundaries, 1.0, TInstant::Zero(), {}};
                TStrategy strategy(hull.Ds->HullCtx, params, index.GetIndexSnapshot(),
                    hull.Ds->Barriers->GetMemViewSnapshot(), &task, true, &yield);
                AssertAction(strategy.Select(), NHullComp::ActDeleteSsts);
                UNIT_ASSERT(retired);
            });
        }

        // An sst whose huge data is mostly garbage, so TStrategyFreeSpace wants to squeeze
        // it, and whose surviving index/inplaced data needs `outputChunks` chunks to write.
        NHullComp::TSstRatioPtr SqueezableRatio(ui64 keepBytes, ui64 hugeGarbage) {
            auto ratio = MakeIntrusive<NHullComp::TSstRatio>();
            ratio->IndexItemsTotal = 1;
            ratio->IndexItemsKeep = 1;
            ratio->InplacedDataTotal = keepBytes;
            ratio->InplacedDataKeep = keepBytes;
            ratio->HugeDataTotal = hugeGarbage;
            ratio->HugeDataKeep = 0;
            return ratio;
        }

        // TStrategyFreeSpace used to be the one ActCompactSsts producer that ignored the
        // budget entirely: it would start a job whose output the VDisk was never going to be
        // allowed to allocate, which aborts and gets reselected for ever.
        Y_UNIT_TEST(FreeSpaceYieldsWhenOutputDoesNotFitTheBudget) {
            TSynthHull hull(17);
            const ui64 chunkSize = hull.Ctx.GetHullCtx()->ChunkSize;
            hull.PutLevel(hull.LastLevelIdx(),
                hull.MakeSst(1, 1, 1, 10, 100, SqueezableRatio(2 * chunkSize, 3 * chunkSize)));

            auto snap = hull.Ds->GetIndexSnapshot();
            NHullComp::TSelectorParams params = {hull.Boundaries, 1.0, TInstant::Seconds(0), {}};
            params.FreeChunksBudget = 1;

            TTask task;
            TStrategyFreeSpace tight(snap.HullCtx, params, snap.LogoBlobsSnap, &task);
            AssertAction(tight.Select(), NHullComp::ActNothing);
        }

        Y_UNIT_TEST(FreeSpaceSqueezesWhenTheBudgetAllowsIt) {
            TSynthHull hull(17);
            const ui64 chunkSize = hull.Ctx.GetHullCtx()->ChunkSize;
            hull.PutLevel(hull.LastLevelIdx(),
                hull.MakeSst(1, 1, 1, 10, 100, SqueezableRatio(2 * chunkSize, 3 * chunkSize)));

            auto snap = hull.Ds->GetIndexSnapshot();
            NHullComp::TSelectorParams params = {hull.Boundaries, 1.0, TInstant::Seconds(0), {}};
            params.FreeChunksBudget = Max<ui32>();

            TTask task;
            TStrategyFreeSpace roomy(snap.HullCtx, params, snap.LogoBlobsSnap, &task);
            AssertAction(roomy.Select(), NHullComp::ActCompactSsts);
            UNIT_ASSERT_VALUES_EQUAL(CountSstsToDelete(task), 1u);
        }

        // Same gap in the squeeze strategy, except that it may skip an sst that does not fit
        // and keep looking: a smaller stale one further down the scan may still fit.
        Y_UNIT_TEST(SqueezeSkipsSstsThatDoNotFitTheBudget) {
            TSynthHull hull(17);
            const ui64 chunkSize = hull.Ctx.GetHullCtx()->ChunkSize;
            hull.PutLevel(hull.LastLevelIdx(), hull.MakeSst(1, 1, 1, 10, 100, hull.KeepRatio(3 * chunkSize)));
            hull.PutLevel(hull.LastLevelIdx(), hull.MakeSst(1, 2, 2, 11, 100, hull.KeepRatio(chunkSize / 4)));

            auto snap = hull.Ds->GetIndexSnapshot();
            const TInstant squeezeBefore = TInstant::Seconds(1);
            NHullComp::TSelectorParams params = {hull.Boundaries, 1.0, squeezeBefore, {}};
            params.FreeChunksBudget = 1;

            TTask task;
            TStrategySqueeze squeeze(snap.HullCtx, params, snap.LogoBlobsSnap, &task, squeezeBefore);
            AssertAction(squeeze.Select(), NHullComp::ActCompactSsts);
            // The big one was skipped; the small one was taken.
            UNIT_ASSERT_VALUES_EQUAL(CountSstsToDelete(task), 1u);
            TLeveledSstsIterator it(&task.GetSstsToDelete());
            it.SeekToFirst();
            UNIT_ASSERT_VALUES_EQUAL(it.Get().SstPtr->AllChunks.front(), 11u);
        }

        Y_UNIT_TEST(SqueezeYieldsWhenNothingFitsTheBudget) {
            TSynthHull hull(17);
            const ui64 chunkSize = hull.Ctx.GetHullCtx()->ChunkSize;
            hull.PutLevel(hull.LastLevelIdx(), hull.MakeSst(1, 1, 1, 10, 100, hull.KeepRatio(3 * chunkSize)));

            auto snap = hull.Ds->GetIndexSnapshot();
            const TInstant squeezeBefore = TInstant::Seconds(1);
            NHullComp::TSelectorParams params = {hull.Boundaries, 1.0, squeezeBefore, {}};
            params.FreeChunksBudget = 1;

            TTask task;
            TStrategySqueeze squeeze(snap.HullCtx, params, snap.LogoBlobsSnap, &task, squeezeBefore);
            AssertAction(squeeze.Select(), NHullComp::ActNothing);
        }

        // Whatever picked the job, it has to say what it will cost: that number is what a
        // later admission step can hand out, and what the job can reserve from PDisk.
        Y_UNIT_TEST(EmergencyPublishesItsMeasuredForecast) {
            TSynthHull hull(17);
            const ui64 keep = hull.Ctx.GetHullCtx()->ChunkSize / 3;
            hull.PutLevel(hull.LastLevelIdx(), hull.MakeSst(1, 1, 1, 10, 100, hull.KeepRatio(keep)));
            hull.PutLevel(hull.LastLevelIdx(), hull.MakeSst(1, 2, 2, 11, 100, hull.KeepRatio(keep)));

            auto snap = hull.Ds->GetIndexSnapshot();
            TTask task;
            NHullComp::TSelectorParams params = {hull.Boundaries, 1.0, TInstant::Seconds(0), {}};
            params.FreeChunksBudget = 1;
            params.EmergencyMode = true;

            TStrategy strategy(snap.HullCtx, params, std::move(snap.LogoBlobsSnap), snap.BarriersSnap.GetMemViewSnap(),
                    &task, true);
            AssertAction(SelectInActorContext(strategy), NHullComp::ActCompactSsts);
            AssertStrategy(task.SelectStrategy, NHullComp::ESelectStrategy::Emergency);
            UNIT_ASSERT(task.Forecast.Valid);
            UNIT_ASSERT_VALUES_EQUAL(task.Forecast.InputChunks, 2u);
            UNIT_ASSERT_VALUES_EQUAL(task.Forecast.OutputChunks, 1u);
            // Two chunks in, one out: worth admitting even on a disk with little room left.
            UNIT_ASSERT_VALUES_EQUAL(task.Forecast.NetChunks(), 1);
        }

        Y_UNIT_TEST(ExplicitJobCarriesAForecast) {
            TExplicitFixture f;
            auto snap = f.Hull.Ds->GetIndexSnapshot();
            auto params = f.Params(2, f.Requested);

            TTask task;
            TStrategy strategy(snap.HullCtx, params, std::move(snap.LogoBlobsSnap), snap.BarriersSnap.GetMemViewSnap(),
                    &task, true);
            AssertAction(SelectInActorContext(strategy), NHullComp::ActCompactSsts);
            AssertStrategy(task.SelectStrategy, NHullComp::ESelectStrategy::Explicit);
            UNIT_ASSERT(task.Forecast.Valid);
            UNIT_ASSERT_VALUES_EQUAL(task.Forecast.InputChunks, CountSstsToDelete(task));
            UNIT_ASSERT(task.Forecast.OutputChunks >= 1);
            // The selection already trimmed itself to the budget, so the forecast does not
            // ask for more than that budget.
            UNIT_ASSERT(task.Forecast.OutputChunks <= params.FreeChunksBudget);
        }

        Y_UNIT_TEST(NoForecastWithoutAJobThatWritesChunks) {
            TSynthHull hull(17);
            auto snap = hull.Ds->GetIndexSnapshot();
            TTask task;
            NHullComp::TSelectorParams params = {hull.Boundaries, 1.0, TInstant::Seconds(0), {}};
            TStrategy strategy(snap.HullCtx, params, std::move(snap.LogoBlobsSnap), snap.BarriersSnap.GetMemViewSnap(),
                    &task, true);
            AssertAction(SelectInActorContext(strategy), NHullComp::ActNothing);
            UNIT_ASSERT(!task.Forecast.Valid);
        }

        Y_UNIT_TEST(EstimateOutputChunksIsConservative) {
            UNIT_ASSERT_VALUES_EQUAL(TUtils::EstimateOutputChunks(0, 4096), 0u);
            UNIT_ASSERT_VALUES_EQUAL(TUtils::EstimateOutputChunks(1, 4096), 1u);
            const ui32 usable = 4096 - sizeof(TIdxDiskPlaceHolder);
            UNIT_ASSERT(TUtils::EstimateOutputChunks(usable, 4096) >= 1);
            UNIT_ASSERT(TUtils::EstimateOutputChunks(usable * 2, 4096) >= 2);
        }

        // Same packing as EstimateOutputStripeBlocks: 10% slack, one placeholder per stripe,
        // each stripe aligned up to an append block.
        ui32 ExpectedStripeBlocks(ui64 keepBytes, ui32 append, ui32 maxStripe) {
            const ui32 capacity = static_cast<ui32>(
                (ui64(maxStripe) + append - 1) / append * append);
            const ui32 suffix = sizeof(TIdxDiskPlaceHolder);
            const ui32 usable = capacity > suffix ? capacity - suffix : 0;
            const ui64 withSlack = keepBytes + keepBytes / 10;
            ui32 blocks = 0;
            ui64 left = withSlack;
            while (left) {
                const ui64 piece = Min<ui64>(left, usable);
                blocks += static_cast<ui32>((piece + suffix + append - 1) / append);
                left -= piece;
            }
            return blocks;
        }

        using TBlockUtils = ::NKikimr::NHullComp::TUtils<TKeyBlock, TMemRecBlock>;
        using TBlockTask = ::NKikimr::NHullComp::TTask<TKeyBlock, TMemRecBlock>;

        TBlocksSstPtr MakeBareSst(TSynthHull &hull, ui32 idxBytes) {
            auto sst = MakeIntrusive<TBlocksSst>(hull.Ctx.GetVCtx());
            sst->Info.IdxTotalSize = idxBytes;
            sst->Info.Chunks = 1;
            sst->Info.Items = 1;
            sst->Info.FirstLsn = 1;
            sst->Info.LastLsn = 1;
            return sst;
        }

        // A stripe SST shares its chunk. The forecast must release the extent, in
        // append blocks, and must not promise the chunk back.
        Y_UNIT_TEST(StripeInputReleasesBlocksNotTheChunk) {
            TSynthHull hull(1);
            const ui32 append = 4096;
            auto chunkSst = MakeBareSst(hull, 100);
            chunkSst->AllChunks.push_back(3);

            auto stripeSst = MakeBareSst(hull, 100);
            stripeSst->AllChunks.push_back(7);
            stripeSst->HeapStripe = TDiskPart(7, append, append * 2 + 10);

            TBlockTask task;
            task.CompactSsts.PushOneSst(1, chunkSst);
            task.CompactSsts.PushOneSst(1, stripeSst);

            const auto forecast = TBlockUtils::ForecastCompactSsts(task.CompactSsts, ChunkSize, append, 0);
            UNIT_ASSERT(forecast.Valid);
            UNIT_ASSERT_VALUES_EQUAL(forecast.InputChunks, 1u);
            UNIT_ASSERT_VALUES_EQUAL(forecast.StripeBlocksReleased, 3u);
            UNIT_ASSERT(forecast.OutputChunks >= 1);
            UNIT_ASSERT_VALUES_EQUAL(forecast.StripeBlocksAllocated, 0u);

            // No append block size: the extent still is not an exclusive chunk, and
            // the block count stays unknown rather than a guessed 1.
            const auto unknown = TBlockUtils::ForecastCompactSsts(task.CompactSsts, ChunkSize, 0, 0);
            UNIT_ASSERT_VALUES_EQUAL(unknown.InputChunks, 1u);
            UNIT_ASSERT_VALUES_EQUAL(unknown.StripeBlocksReleased, 0u);
        }

        Y_UNIT_TEST(StripeReleaseRoundsUpToAppendBlock) {
            UNIT_ASSERT_VALUES_EQUAL(TBlockUtils::SstReleasedStripeBlocks(
                *MakeIntrusive<TBlocksSst>(TTestContexts().GetVCtx()), 4096), 0u);

            TSynthHull hull(1);
            auto exact = MakeBareSst(hull, 1);
            exact->HeapStripe = TDiskPart(1, 0, 8192);
            UNIT_ASSERT_VALUES_EQUAL(TBlockUtils::SstReleasedStripeBlocks(*exact, 4096), 2u);

            auto over = MakeBareSst(hull, 1);
            over->HeapStripe = TDiskPart(1, 0, 8193);
            UNIT_ASSERT_VALUES_EQUAL(TBlockUtils::SstReleasedStripeBlocks(*over, 4096), 3u);
        }

        // Blocks/Barriers output goes into the stripe heap. LogoBlobs do not, even if
        // a stripe size is passed in.
        Y_UNIT_TEST(StripeOutputIsBlocksForBlocksAndChunksForLogoBlobs) {
            TSynthHull hull(1);
            const ui32 append = 128;
            const ui32 maxStripe = 1u << 20;
            const ui32 keep = 100;
            auto sst = MakeBareSst(hull, keep);
            sst->AllChunks.push_back(4);
            sst->HeapStripe = TDiskPart(4, 0, append); // one block in

            TBlockTask task;
            task.CompactSsts.PushOneSst(1, sst);
            const auto striped = TBlockUtils::ForecastCompactSsts(task.CompactSsts, ChunkSize, append, maxStripe);
            UNIT_ASSERT_VALUES_EQUAL(striped.OutputChunks, 0u);
            UNIT_ASSERT_VALUES_EQUAL(striped.InputChunks, 0u);
            UNIT_ASSERT_VALUES_EQUAL(striped.StripeBlocksReleased, 1u);
            // 110 bytes of slack plus the placeholder is more than one 128-byte block
            // and less than two, so a missing placeholder or a missed round-up shows up.
            const ui64 written = ui64(keep + keep / 10) + sizeof(TIdxDiskPlaceHolder);
            UNIT_ASSERT(written > append && written <= append * 2);
            UNIT_ASSERT_VALUES_EQUAL(striped.StripeBlocksAllocated, (written + append - 1) / append);

            // Larger than one stripe: several extents, still no exclusive chunk.
            const ui32 tinyStripe = append * 4;
            const ui32 manyKeep = 4000;
            const ui32 many = ExpectedStripeBlocks(manyKeep, append, tinyStripe);
            UNIT_ASSERT(many > tinyStripe / append);
            auto fat = MakeBareSst(hull, manyKeep);
            fat->HeapStripe = TDiskPart(4, 0, append);
            TBlockTask fatTask;
            fatTask.CompactSsts.PushOneSst(1, fat);
            const auto splitForecast = TBlockUtils::ForecastCompactSsts(
                fatTask.CompactSsts, ChunkSize, append, tinyStripe);
            UNIT_ASSERT_VALUES_EQUAL(splitForecast.OutputChunks, 0u);
            UNIT_ASSERT_VALUES_EQUAL(splitForecast.StripeBlocksAllocated, many);
            UNIT_ASSERT_VALUES_EQUAL(splitForecast.StripeBlocksReleased, 1u);

            TTask logoTask;
            auto logo = hull.MakeSst(1, 1, 1, 9, 100, hull.KeepRatio(keep));
            logo->HeapStripe = TDiskPart(9, 0, append * 3);
            logoTask.CompactSsts.PushOneSst(1, logo);
            const auto logoForecast = TUtils::ForecastCompactSsts(logoTask.CompactSsts, ChunkSize, append, maxStripe);
            UNIT_ASSERT(logoForecast.OutputChunks >= 1);
            UNIT_ASSERT_VALUES_EQUAL(logoForecast.StripeBlocksAllocated, 0u);
            UNIT_ASSERT_VALUES_EQUAL(logoForecast.InputChunks, 0u);
            UNIT_ASSERT_VALUES_EQUAL(logoForecast.StripeBlocksReleased, 3u);
        }

        // The selector publishes the stripe numbers, and a job that only writes a
        // stripe is not refused for lack of exclusive chunks.
        Y_UNIT_TEST(BlocksJobForecastLivesInTheStripe) {
            TSynthHull hull(17);
            for (ui32 i = 0; i < 17; ++i) {
                hull.Ds->Blocks->CurSlice->SortedLevels.push_back(
                    TSortedLevel<TKeyBlock, TMemRecBlock>(TKeyBlock()));
            }
            const ui32 append = 4096;
            auto sst = MakeBareSst(hull, 100);
            TTrackableVector<TBlocksSst::TRec> index(TMemoryConsumer(hull.Ctx.GetVCtx()->SstIndex));
            index.emplace_back(TKeyBlock(1), TMemRecBlock(1));
            sst->LoadLinearIndex(std::move(index));
            sst->AssignedSstId = 42;
            sst->AllChunks.push_back(7);
            sst->HeapStripe = TDiskPart(7, 0, append * 2);
            auto &level = hull.Ds->Blocks->CurSlice->SortedLevels[hull.Ds->Blocks->CurSlice->SortedLevels.size() - 1];
            level.Put(sst);

            THashSet<ui64> ids{42};
            NHullComp::TSelectorParams params = {hull.Boundaries, 1.0, TInstant::Seconds(0),
                NHullComp::TFullCompactionAttrs(1, TInstant::Seconds(0), ids)};
            params.FreeChunksBudget = 0;
            params.AppendBlockSize = append;
            params.StripeSstBytes = 1u << 20;

            using TBlockStrategy = ::NKikimr::NHullComp::TStrategy<TKeyBlock, TMemRecBlock>;
            TBlockTask task;
            TBlockStrategy strategy(hull.Ds->HullCtx, params, hull.Ds->Blocks->GetSliceSnapshot(), std::nullopt,
                &task, true);
            AssertAction(SelectInActorContext(strategy), NHullComp::ActCompactSsts);
            UNIT_ASSERT(task.Forecast.Valid);
            UNIT_ASSERT_VALUES_EQUAL(task.Forecast.InputChunks, 0u);
            UNIT_ASSERT_VALUES_EQUAL(task.Forecast.OutputChunks, 0u);
            UNIT_ASSERT_VALUES_EQUAL(task.Forecast.StripeBlocksReleased, 2u);
            UNIT_ASSERT_VALUES_EQUAL(task.Forecast.StripeBlocksAllocated, ExpectedStripeBlocks(100, append, 1u << 20));
            UNIT_ASSERT_VALUES_EQUAL(task.Forecast.StripeBlocksAllocated, 1u);

            // Allocator off: the same SST is rewritten into an exclusive chunk, which
            // a zero budget cannot pay for, so the job is not started.
            params.StripeSstBytes = 0;
            TBlockTask chunkTask;
            TBlockStrategy chunkStrategy(hull.Ds->HullCtx, params, hull.Ds->Blocks->GetSliceSnapshot(), std::nullopt,
                &chunkTask, true);
            AssertAction(SelectInActorContext(chunkStrategy), NHullComp::ActNothing);
            UNIT_ASSERT(!chunkTask.Forecast.Valid);
        }

        // Emergency measures the candidate itself. A stripe SST in that set must
        // show up as released blocks, not as another input chunk.
        Y_UNIT_TEST(EmergencyForecastSplitsStripeFromChunks) {
            TSynthHull hull(17);
            const ui32 append = 4096;
            const ui64 keep = hull.Ctx.GetHullCtx()->ChunkSize / 3;
            hull.PutLevel(hull.LastLevelIdx(), hull.MakeSst(1, 1, 1, 10, 100, hull.KeepRatio(keep)));
            auto stripe = hull.MakeSst(1, 2, 2, 11, 100, hull.KeepRatio(1000));
            stripe->HeapStripe = TDiskPart(11, 0, append * 3);
            hull.PutLevel(hull.LastLevelIdx(), stripe);
            hull.PutLevel(hull.LastLevelIdx(), hull.MakeSst(1, 3, 3, 12, 100, hull.KeepRatio(keep)));

            auto snap = hull.Ds->GetIndexSnapshot();
            TTask task;
            NHullComp::TSelectorParams params = {hull.Boundaries, 1.0, TInstant::Seconds(0), {}};
            params.FreeChunksBudget = 1;
            params.EmergencyMode = true;
            params.AppendBlockSize = append;

            TStrategy strategy(snap.HullCtx, params, std::move(snap.LogoBlobsSnap), snap.BarriersSnap.GetMemViewSnap(),
                &task, true);
            AssertAction(SelectInActorContext(strategy), NHullComp::ActCompactSsts);
            AssertStrategy(task.SelectStrategy, NHullComp::ESelectStrategy::Emergency);
            UNIT_ASSERT(task.Forecast.Valid);
            UNIT_ASSERT_VALUES_EQUAL(task.Forecast.InputChunks, 2u);
            UNIT_ASSERT_VALUES_EQUAL(task.Forecast.OutputChunks, 1u);
            UNIT_ASSERT_VALUES_EQUAL(task.Forecast.StripeBlocksReleased, 3u);
            UNIT_ASSERT_VALUES_EQUAL(task.Forecast.StripeBlocksAllocated, 0u);
            UNIT_ASSERT_VALUES_EQUAL(task.Forecast.NetChunks(), 1);
        }

        // SSTs made of real records: full blob ids, a local part each unless a test says otherwise, record sizes that
        // match the blob ids. Each SST takes one chunk, as TWriter writes them (HullSstSizeInChunksFresh,
        // HullSstSizeInChunksLevel). Blobs are two chunks long unless a test says otherwise, so a part takes a little
        // over half a chunk, inline or in a huge slot, and an SST holds one inline part at most.
        struct TLevel0Hull {
            static constexpr ui32 Chunk = 8 << 20;

            TSynthHull Hull{17, Chunk};
            const TBlobStorageGroupType GType = Hull.Ctx.GetVCtx()->Top->GType;
            const EBlobHeaderMode HeaderMode = Hull.Ctx.GetHullCtx()->VCfg->BlobHeaderMode;
            const ui32 BlobSize;
            ui64 Lsn = 0;

            struct TRecord {
                ui64 TabletId;
                ui32 Step;
                ui8 PartIdx;
                bool Huge;
                ui8 Parts = 1; // from PartIdx on; several huge ones are a record with an outbound array
                TIngress Ingress = {};
            };

            explicit TLevel0Hull(ui32 blobSize = 2 * Chunk)
                : BlobSize(blobSize)
            {}

            TLogoBlobID BlobId(ui64 tabletId, ui32 step) const {
                return TLogoBlobID(tabletId, 1, step, 0, BlobSize, 0);
            }

            ui32 PartRecordSize() const {
                return TDiskBlob::CalculateBlobSize(GType, BlobId(1, 1), NMatrix::TVectorType::MakeOneHot(0,
                    GType.TotalPartCount()), HeaderMode);
            }

            // An SST in chunk `chunkIdx`, its huge parts in slots of their own. The records must fit the chunk, as
            // TWriter writes them.
            TLogoBlobsSstPtr MakeSst(std::vector<TRecord> records, ui32 chunkIdx) {
                std::sort(records.begin(), records.end(), [&](const TRecord& x, const TRecord& y) {
                    return BlobId(x.TabletId, x.Step) < BlobId(y.TabletId, y.Step);
                });
                auto sst = MakeIntrusive<TLogoBlobsSst>(Hull.Ctx.GetVCtx());
                TTrackableVector<TLogoBlobsSst::TRec> index(TMemoryConsumer(Hull.Ctx.GetVCtx()->SstIndex));
                ui32 inlineOffset = 0;
                for (const TRecord& r : records) {
                    const TLogoBlobID id = BlobId(r.TabletId, r.Step);
                    NMatrix::TVectorType parts(0, GType.TotalPartCount());
                    for (ui8 partIdx = r.PartIdx; partIdx < r.PartIdx + r.Parts; ++partIdx) {
                        parts.Set(partIdx);
                    }
                    const ui32 size = TDiskBlob::CalculateBlobSize(GType, id, parts, HeaderMode);
                    TMemRecLogoBlob memRec(r.Ingress.ReplaceLocal(GType, parts));
                    if (!r.Parts) {
                        memRec.SetNoBlob();
                    } else if (r.Huge && r.Parts > 1) {
                        ui32 hugeSize = 0;
                        for (ui8 partIdx : parts) {
                            const ui32 partSize = TDiskBlob::CalculateBlobSize(GType, id,
                                NMatrix::TVectorType::MakeOneHot(partIdx, GType.TotalPartCount()), HeaderMode);
                            sst->LoadedOutbound.emplace_back(HugeChunkIdx(r.TabletId, r.Step, partIdx), 0, partSize);
                            hugeSize += partSize;
                        }
                        memRec.SetManyHugeBlobs(static_cast<ui32>(sst->LoadedOutbound.size() - r.Parts), r.Parts, hugeSize);
                        sst->Info.HugeDataTotalSize += hugeSize + r.Parts * sizeof(TDiskPart);
                        sst->Info.OutboundItems += r.Parts;
                        ++sst->Info.ItemsWithHugeData;
                    } else if (r.Huge) {
                        memRec.SetHugeBlob(TDiskPart(HugeChunkIdx(r.TabletId, r.Step, r.PartIdx), 0, size));
                        sst->Info.HugeDataTotalSize += size;
                        ++sst->Info.ItemsWithHugeData;
                    } else {
                        memRec.SetDiskBlob(TDiskPart(chunkIdx, inlineOffset, size));
                        inlineOffset += size;
                        sst->Info.InplaceDataTotalSize += size;
                        ++sst->Info.ItemsWithInplacedData;
                    }
                    index.emplace_back(TKeyLogoBlob(id), memRec);
                }
                // the inline data and the index share the chunk
                UNIT_ASSERT(inlineOffset + records.size() * sizeof(TLogoBlobsSst::TRec) <= Chunk);
                sst->LoadLinearIndex(index);
                sst->AllChunks = {chunkIdx};
                sst->Info.Chunks = 1;
                sst->Info.Items = records.size();
                sst->Info.IdxTotalSize = sizeof(TLogoBlobsSst::TRec) * records.size();
                sst->Info.FirstLsn = Lsn + 1;
                Lsn += records.size();
                sst->Info.LastLsn = Lsn;
                sst->ResetStorageRatio();
                return sst;
            }

            static ui32 HugeChunkIdx(ui64 tabletId, ui32 step, ui8 partIdx) {
                return static_cast<ui32>(1000 + tabletId * 1000 + step * 10 + partIdx);
            }

            // Keeps the ratio TWriter left for the SST, as for one written since the selector last calculated ratios.
            static void KeepWritersRatio(const TLogoBlobsSstPtr& sst) {
                sst->StorageRatio.Set(sst->StorageRatio.Get(), TInstant::Max());
            }

            TLogoBlobsSstPtr PutL0(std::vector<TRecord> records, ui32 chunkIdx) {
                TLogoBlobsSstPtr sst = MakeSst(std::move(records), chunkIdx);
                Hull.PutL0(sst);
                return sst;
            }

            TLogoBlobsSstPtr PutLevel(ui32 levelIdx, std::vector<TRecord> records, ui32 chunkIdx) {
                TLogoBlobsSstPtr sst = MakeSst(std::move(records), chunkIdx);
                Hull.PutLevel(levelIdx, sst);
                return sst;
            }

            // What a compaction of the whole Level 0 leaves: Level 0 empty, its output on a sorted level.
            TLogoBlobsSstPtr CompactLevel0(ui32 levelIdx, std::vector<TRecord> output, ui32 chunkIdx) {
                auto& level0 = Hull.Ds->LogoBlobs->CurSlice->Level0;
                level0.Segs = MakeIntrusive<TUnorderedLevelSegments<TKeyLogoBlob, TMemRecLogoBlob>>(Hull.Ctx.GetVCtx());
                return PutLevel(levelIdx, std::move(output), chunkIdx);
            }

            // a hard barrier covering every blob the tablet wrote
            void Drop(ui64 tabletId) {
                Hull.Ds->Barriers->PutToFresh(++Lsn, TKeyBarrier(tabletId, 0, 1, 1, true),
                    TMemRecBarrier(1, 1000, TBarrierIngress()));
            }

            NHullComp::EAction Select(TTask &task, ui32 budget, bool emergencyMode) {
                auto snap = Hull.Ds->GetIndexSnapshot();
                NHullComp::TSelectorParams params = {Hull.Boundaries, 1.0, TInstant::Seconds(0), {}};
                params.FreeChunksBudget = budget;
                params.EmergencyMode = emergencyMode;
                TStrategy strategy(snap.HullCtx, params, std::move(snap.LogoBlobsSnap),
                    snap.BarriersSnap.GetMemViewSnap(), &task, true);
                return SelectInActorContext(strategy);
            }

            std::vector<std::pair<ui32, const TLogoBlobsSst*>> SstsToDelete(const TTask& task) const {
                std::vector<std::pair<ui32, const TLogoBlobsSst*>> res;
                TLeveledSstsIterator it(&task.GetSstsToDelete());
                for (it.SeekToFirst(); it.Valid(); it.Next()) {
                    res.emplace_back(it.Get().Level, it.Get().SstPtr.Get());
                }
                return res;
            }

            static bool Contains(const std::vector<std::pair<ui32, const TLogoBlobsSst*>>& ssts, ui32 level,
                    const TLogoBlobsSstPtr& sst) {
                const std::pair<ui32, const TLogoBlobsSst*> item(level, sst.Get());
                return std::find(ssts.begin(), ssts.end(), item) != ssts.end();
            }
        };

        // A table was dropped while writes were stopped for lack of space. Its tablet's huge
        // blobs are referenced from a Level 0 SST that also holds a live record of another
        // tablet, so the SST can be neither deleted whole nor left as it is. Level 0 is far
        // below the rank Balance needs, and nothing new arrives to fill it.
        struct TDroppedTabletInLevel0 : TLevel0Hull {
            static constexpr ui64 DroppedTablet = 1;
            static constexpr ui64 LiveTablet = 2;
            static constexpr ui32 HugeBlobs = 3;
            TLogoBlobsSstPtr Mixed;

            // Fresh compaction writes the dropped tablet's huge blobs, 1.5 chunks of garbage, and
            // the first live record into one SST; the second live record does not fit its chunk and
            // starts another one.
            TDroppedTabletInLevel0() {
                std::vector<TRecord> records;
                for (ui32 step = 1; step <= HugeBlobs; ++step) {
                    records.push_back({DroppedTablet, step, 0, true});
                }
                records.push_back({LiveTablet, 1, 0, false});
                Mixed = PutL0(std::move(records), 10);
                PutL0({{LiveTablet, 2, 0, false}}, 11);

                // Unrelated live data on the first partially sorted level and on the last level.
                PutLevel(0, {{3, 1, 0, false}}, 20);
                PutLevel(Hull.LastLevelIdx(), {{3, 2, 0, false}}, 21);

                Drop(DroppedTablet);
            }

            // Every partially sorted level in use, with no level overlapping the next one.
            void FillPartiallySortedLevels() {
                const ui32 partiallySortedLevels = Hull.Boundaries->SortedParts * 2;
                for (ui32 i = 1; i < partiallySortedLevels; ++i) {
                    PutLevel(i, {{4, i, 0, false}}, 30 + i);
                }
            }
        };

        Y_UNIT_TEST(EmergencyRewritesMixedLevel0SstWithCollectedHugeBlobs) {
            TDroppedTabletInLevel0 f;
            TTask task;
            AssertAction(f.Select(task, 2, true), NHullComp::ActCompactSsts);
            AssertStrategy(task.SelectStrategy, NHullComp::ESelectStrategy::Emergency);

            // The selector itself found the SST to be mixed: live index, collected huge data.
            const NHullComp::TSstRatioPtr ratio = f.Mixed->StorageRatio.Get();
            UNIT_ASSERT(ratio);
            UNIT_ASSERT_VALUES_EQUAL(ratio->IndexItemsKeep, 1u);
            UNIT_ASSERT_VALUES_EQUAL(ratio->HugeDataTotal, ui64(TDroppedTabletInLevel0::HugeBlobs) * f.PartRecordSize());
            UNIT_ASSERT_VALUES_EQUAL(ratio->HugeDataKeep, 0u);

            // Level 0 goes to the first empty partially sorted level, the way Balance takes it. Only
            // the mixed SST is rewritten: taking the other one too would write another chunk and
            // reclaim nothing more.
            UNIT_ASSERT_VALUES_EQUAL(task.CompactSsts.TargetLevel, 2u);
            const auto deleted = f.SstsToDelete(task);
            UNIT_ASSERT_VALUES_EQUAL(deleted.size(), 1u);
            UNIT_ASSERT(f.Contains(deleted, 0, f.Mixed));

            // Rewriting the live record costs as many chunks as it releases; the collected huge
            // blobs are what makes the job worth it.
            UNIT_ASSERT(task.Forecast.Valid);
            UNIT_ASSERT_VALUES_EQUAL(task.Forecast.OutputChunks, 1u);
            UNIT_ASSERT_VALUES_EQUAL(task.Forecast.InputChunks, 1u);
            UNIT_ASSERT_VALUES_EQUAL(task.Forecast.HugeGarbageBytes,
                ui64(TDroppedTabletInLevel0::HugeBlobs) * f.PartRecordSize());
        }

        Y_UNIT_TEST(EmergencyLevel0RewriteRespectsTheBudget) {
            TDroppedTabletInLevel0 f;
            TTask task;
            AssertAction(f.Select(task, 0, true), NHullComp::ActNothing);
            UNIT_ASSERT(!task.Forecast.Valid);
        }

        // Without space pressure Level 0 stays with Balance, which batches it by its rank.
        Y_UNIT_TEST(Level0RewriteNeedsEmergencyMode) {
            TDroppedTabletInLevel0 f;
            TTask task;
            AssertAction(f.Select(task, 2, false), NHullComp::ActNothing);
        }

        // Balance, which drains the partially sorted levels, does not run in emergency mode either. With none of
        // them empty the SST is rewritten into Level 0, as an explicit compaction of Level 0 is, rather than left
        // for good once an earlier rewrite has taken the last empty one.
        Y_UNIT_TEST(EmergencyLevel0RewriteStaysInLevel0WithoutAnEmptyPartiallySortedLevel) {
            TDroppedTabletInLevel0 f;
            f.FillPartiallySortedLevels();
            TTask task;
            AssertAction(f.Select(task, 2, true), NHullComp::ActCompactSsts);
            AssertStrategy(task.SelectStrategy, NHullComp::ESelectStrategy::Emergency);
            UNIT_ASSERT_VALUES_EQUAL(task.CompactSsts.TargetLevel, 0u);
            const auto deleted = f.SstsToDelete(task);
            UNIT_ASSERT_VALUES_EQUAL(deleted.size(), 1u);
            UNIT_ASSERT(f.Contains(deleted, 0, f.Mixed));
            UNIT_ASSERT_VALUES_EQUAL(task.Forecast.OutputChunks, 1u);
        }

        // Two overlapping Level 0 SSTs with huge parts of a dropped tablet: two in the older one, five in the newer one.
        // Blobs X1..X3 of a live tablet have part 0 inline in the older one and part 1 in huge slots in the newer one,
        // as after the huge blob size has changed. A blob is a chunk long, so a part takes a quarter of a chunk.
        // Rewriting both SSTs together writes X1..X3 inline, half a chunk each: their output is three parts bigger
        // than the inline data they hold, and takes two chunks.
        struct TBlobSplitBetweenLevel0Ssts : TLevel0Hull {
            static constexpr ui64 DroppedTablet = 1;
            static constexpr ui64 LiveTablet = 2;
            static constexpr ui32 SplitBlobs = 3;
            TLogoBlobsSstPtr Older;
            TLogoBlobsSstPtr Newer;

            TBlobSplitBetweenLevel0Ssts()
                : TLevel0Hull(Chunk)
            {
                std::vector<TRecord> older;
                std::vector<TRecord> newer;
                for (ui32 step = 1; step <= SplitBlobs; ++step) {
                    older.push_back({LiveTablet, step, 0, false});
                    newer.push_back({LiveTablet, step, 1, true});
                }
                for (ui32 step = 1; step <= 7; ++step) {
                    (step <= 2 ? older : newer).push_back({DroppedTablet, step, 0, true});
                }
                Older = PutL0(std::move(older), 10);
                Newer = PutL0(std::move(newer), 11);
                Drop(DroppedTablet);
            }
        };

        // One chunk of budget: each SST alone fits it, both together do not. Only the newer one has a chunk of garbage.
        Y_UNIT_TEST(EmergencyLevel0RunCountsHugePartsItInlines) {
            TBlobSplitBetweenLevel0Ssts f;
            TTask task;
            AssertAction(f.Select(task, 1, true), NHullComp::ActCompactSsts);
            AssertStrategy(task.SelectStrategy, NHullComp::ESelectStrategy::Emergency);
            const auto deleted = f.SstsToDelete(task);
            UNIT_ASSERT_VALUES_EQUAL(deleted.size(), 1u);
            UNIT_ASSERT(f.Contains(deleted, 0, f.Newer));
            UNIT_ASSERT_VALUES_EQUAL(task.Forecast.OutputChunks, 1u);
            UNIT_ASSERT_VALUES_EQUAL(task.Forecast.InputChunks, 1u);
            UNIT_ASSERT_VALUES_EQUAL(task.Forecast.HugeGarbageBytes, 5 * f.PartRecordSize());
        }

        // Two chunks of budget: both SSTs together, which release all the garbage.
        Y_UNIT_TEST(EmergencyLevel0RunWithItsInlinedHugeParts) {
            TBlobSplitBetweenLevel0Ssts f;
            TTask task;
            AssertAction(f.Select(task, 2, true), NHullComp::ActCompactSsts);
            const auto deleted = f.SstsToDelete(task);
            UNIT_ASSERT_VALUES_EQUAL(deleted.size(), 2u);
            UNIT_ASSERT(f.Contains(deleted, 0, f.Older));
            UNIT_ASSERT(f.Contains(deleted, 0, f.Newer));
            UNIT_ASSERT_VALUES_EQUAL(task.Forecast.OutputChunks, 2u);
            UNIT_ASSERT_VALUES_EQUAL(task.Forecast.InputChunks, 2u);
            UNIT_ASSERT_VALUES_EQUAL(task.Forecast.HugeGarbageBytes, 7 * f.PartRecordSize());
        }

        // Two Level 0 SSTs with no inline data, each with a huge part of live blob X and one of a dropped tablet: too
        // little garbage to rewrite either alone. Nothing inline meets the huge parts of X, so rewriting both keeps
        // them in their slots and writes just the index, in one chunk.
        Y_UNIT_TEST(EmergencyLevel0RunOfHugeOnlySstsKeepsItsHugeParts) {
            TLevel0Hull f;
            const TLogoBlobsSstPtr older = f.PutL0({{2, 1, 0, true}, {1, 1, 0, true}}, 10);
            const TLogoBlobsSstPtr newer = f.PutL0({{2, 1, 1, true}, {1, 2, 0, true}}, 11);
            f.Drop(1);

            TTask task;
            AssertAction(f.Select(task, 1, true), NHullComp::ActCompactSsts);
            AssertStrategy(task.SelectStrategy, NHullComp::ESelectStrategy::Emergency);
            const auto deleted = f.SstsToDelete(task);
            UNIT_ASSERT_VALUES_EQUAL(deleted.size(), 2u);
            UNIT_ASSERT(f.Contains(deleted, 0, older));
            UNIT_ASSERT(f.Contains(deleted, 0, newer));
            UNIT_ASSERT_VALUES_EQUAL(task.Forecast.OutputChunks, 1u);
            UNIT_ASSERT_VALUES_EQUAL(task.Forecast.InputChunks, 2u);
            UNIT_ASSERT_VALUES_EQUAL(task.Forecast.HugeGarbageBytes, 2 * f.PartRecordSize());
        }

        // Blobs X1..X9 of a live tablet have part 0 inline on level 2, three blobs to an SST, and part 1 in huge slots,
        // in a Level 0 SST next to six huge parts of a dropped tablet. The last level holds five more of those next to
        // a live record. A blob is a chunk long, so a part takes a quarter of a chunk: an SST of level 2 holds three
        // quarters of one, and packing the SSTs of a level saves nothing.
        struct TSplitBlobsUnderLevel0 : TLevel0Hull {
            static constexpr ui64 DroppedTablet = 1;
            static constexpr ui64 LiveTablet = 2;
            static constexpr ui32 SplitBlobs = 9;
            static constexpr ui32 BlobsPerSst = 3;
            TLogoBlobsSstPtr Level0Sst;
            TLogoBlobsSstPtr LastLevelSst;

            TSplitBlobsUnderLevel0()
                : TLevel0Hull(Chunk)
            {
                std::vector<TRecord> lastLevel = {{3, 1, 0, false}};
                for (ui32 step = 11; step <= 15; ++step) {
                    lastLevel.push_back({DroppedTablet, step, 0, true});
                }
                LastLevelSst = PutLevel(Hull.LastLevelIdx(), std::move(lastLevel), 30);
                for (ui32 first = 1; first <= SplitBlobs; first += BlobsPerSst) {
                    std::vector<TRecord> records;
                    for (ui32 step = first; step < first + BlobsPerSst; ++step) {
                        records.push_back({LiveTablet, step, 0, false});
                    }
                    PutLevel(1, std::move(records), 20 + first);
                }
                std::vector<TRecord> records = Level0Output();
                for (ui32 step = 1; step <= 6; ++step) {
                    records.push_back({DroppedTablet, step, 0, true});
                }
                Level0Sst = PutL0(std::move(records), 10);
                Drop(DroppedTablet);
            }

            std::vector<TRecord> Level0Output() const {
                std::vector<TRecord> records;
                for (ui32 step = 1; step <= SplitBlobs; ++step) {
                    records.push_back({LiveTablet, step, 1, true});
                }
                return records;
            }
        };

        // The Level 0 SST goes to level 1, its huge parts right above the inline ones on level 2. Merging the two
        // levels then writes the blobs inline: eighteen parts, five chunks, more than the four of budget and more
        // than the merge releases. The next job is one that fits.
        Y_UNIT_TEST(EmergencyCrossLevelCountsHugePartsItInlines) {
            TSplitBlobsUnderLevel0 f;
            {
                TTask task;
                AssertAction(f.Select(task, 4, true), NHullComp::ActCompactSsts);
                AssertStrategy(task.SelectStrategy, NHullComp::ESelectStrategy::Emergency);
                UNIT_ASSERT_VALUES_EQUAL(task.CompactSsts.TargetLevel, 1u);
                const auto deleted = f.SstsToDelete(task);
                UNIT_ASSERT_VALUES_EQUAL(deleted.size(), 1u);
                UNIT_ASSERT(f.Contains(deleted, 0, f.Level0Sst));
            }

            f.CompactLevel0(0, f.Level0Output(), 40);
            {
                TTask task;
                AssertAction(f.Select(task, 4, true), NHullComp::ActCompactSsts);
                AssertStrategy(task.SelectStrategy, NHullComp::ESelectStrategy::Emergency);
                UNIT_ASSERT_VALUES_EQUAL(task.CompactSsts.TargetLevel, f.Hull.LastPhysicalLevel());
                const auto deleted = f.SstsToDelete(task);
                UNIT_ASSERT_VALUES_EQUAL(deleted.size(), 1u);
                UNIT_ASSERT(f.Contains(deleted, f.Hull.LastPhysicalLevel(), f.LastLevelSst));
                UNIT_ASSERT_VALUES_EQUAL(task.Forecast.OutputChunks, 1u);
            }
        }

        // After the huge threshold rises, a rewrite puts the same part inline. It takes half a chunk, so
        // charging its huge copy too would make the only cross-level merge appear to save nothing.
        Y_UNIT_TEST(EmergencyCrossLevelCountsDuplicatePartOnce) {
            TLevel0Hull f;
            f.PutLevel(1, {{2, 1, 0, true}}, 20);
            f.PutLevel(0, {{2, 1, 0, false}}, 10);

            TTask task;
            AssertAction(f.Select(task, 2, true), NHullComp::ActCompactSsts);
            AssertStrategy(task.SelectStrategy, NHullComp::ESelectStrategy::Emergency);
            UNIT_ASSERT_VALUES_EQUAL(task.CompactSsts.TargetLevel, 2u);
            UNIT_ASSERT_VALUES_EQUAL(task.Forecast.InputChunks, 2u);
            UNIT_ASSERT_VALUES_EQUAL(task.Forecast.OutputChunks, 1u);
            UNIT_ASSERT_VALUES_EQUAL(task.Forecast.HugeGarbageBytes, 0u);
        }

        Y_UNIT_TEST(EmergencyLevel0CountsDuplicatePartsOnce) {
            TLevel0Hull f(TLevel0Hull::Chunk);
            f.PutL0({{2, 1, 0, true, 2}}, 10);
            f.PutL0({{2, 1, 0, false, 3}}, 11);

            TTask task;
            AssertAction(f.Select(task, 1, true), NHullComp::ActCompactSsts);
            AssertStrategy(task.SelectStrategy, NHullComp::ESelectStrategy::Emergency);
            UNIT_ASSERT_VALUES_EQUAL(task.Forecast.InputChunks, 2u);
            UNIT_ASSERT_VALUES_EQUAL(task.Forecast.OutputChunks, 1u);
        }

        // The older inline copy of part 0 in Level 0 is outside the merge of levels 1 and 2. That merge
        // must still budget for reading part 0 from its huge slot alongside inline part 1.
        Y_UNIT_TEST(EmergencyCrossLevelCountsPartDuplicatedOutsideMerge) {
            TLevel0Hull f;
            f.PutL0({{2, 1, 0, false}}, 30);
            f.PutLevel(1, {{2, 1, 0, true}}, 20);
            f.PutLevel(0, {{2, 1, 1, false}}, 10);

            TTask task;
            AssertAction(f.Select(task, 1, true), NHullComp::ActNothing);
        }

        // Huge parts of tablets 100 and 300 on level 1, an inline record of tablet 200 on level 2: the key ranges
        // overlap, but no blob is in both SSTs. Merging them keeps the huge parts in their slots and writes one chunk
        // instead of two.
        Y_UNIT_TEST(EmergencyCrossLevelCountsOnlyHugePartsOfSharedBlobs) {
            TLevel0Hull f(TLevel0Hull::Chunk);
            const TLogoBlobsSstPtr upper = f.PutLevel(0, {{100, 1, 0, true}, {100, 2, 0, true}, {300, 1, 0, true},
                {300, 2, 0, true}}, 10);
            const TLogoBlobsSstPtr lower = f.PutLevel(1, {{200, 1, 0, false}}, 20);

            TTask task;
            AssertAction(f.Select(task, 1, true), NHullComp::ActCompactSsts);
            AssertStrategy(task.SelectStrategy, NHullComp::ESelectStrategy::Emergency);
            UNIT_ASSERT_VALUES_EQUAL(task.CompactSsts.TargetLevel, 2u);
            const auto deleted = f.SstsToDelete(task);
            UNIT_ASSERT_VALUES_EQUAL(deleted.size(), 2u);
            UNIT_ASSERT(f.Contains(deleted, 1, upper));
            UNIT_ASSERT(f.Contains(deleted, 2, lower));
            UNIT_ASSERT_VALUES_EQUAL(task.Forecast.OutputChunks, 1u);
            UNIT_ASSERT_VALUES_EQUAL(task.Forecast.InputChunks, 2u);
            // the selector's ratio pass found no other SST with the blobs
            const NHullComp::TSstRatioPtr ratio = upper->StorageRatio.Get();
            UNIT_ASSERT(ratio && ratio->InlinableHugeDataKeep);
            UNIT_ASSERT_VALUES_EQUAL(*ratio->InlinableHugeDataKeep, 0u);
        }

        // Two sparse Level 0 SSTs: huge parts of a live tablet's blobs in one, an inline record of another blob of it
        // in the other one, its key among theirs. Packing them writes one chunk instead of two, the huge parts staying
        // in their slots.
        Y_UNIT_TEST(EmergencyLevel0RunCountsOnlyHugePartsOfSharedBlobs) {
            TLevel0Hull f(TLevel0Hull::Chunk);
            const TLogoBlobsSstPtr huge = f.PutL0({{2, 1, 0, true}, {2, 2, 0, true}, {2, 4, 0, true},
                {2, 5, 0, true}}, 10);
            const TLogoBlobsSstPtr inplaced = f.PutL0({{2, 3, 0, false}}, 11);

            TTask task;
            AssertAction(f.Select(task, 1, true), NHullComp::ActCompactSsts);
            AssertStrategy(task.SelectStrategy, NHullComp::ESelectStrategy::Emergency);
            const auto deleted = f.SstsToDelete(task);
            UNIT_ASSERT_VALUES_EQUAL(deleted.size(), 2u);
            UNIT_ASSERT(f.Contains(deleted, 0, huge));
            UNIT_ASSERT(f.Contains(deleted, 0, inplaced));
            UNIT_ASSERT_VALUES_EQUAL(task.Forecast.OutputChunks, 1u);
            UNIT_ASSERT_VALUES_EQUAL(task.Forecast.InputChunks, 2u);
        }

        // As above, with SSTs of different tablets and the ratios TWriter left: not calculated yet, they don't say
        // which blobs the SSTs share, but SSTs whose key ranges don't overlap share none.
        Y_UNIT_TEST(EmergencyLevel0RunOfDisjointSstsCountsNoHugeParts) {
            TLevel0Hull f(TLevel0Hull::Chunk);
            const TLogoBlobsSstPtr huge = f.PutL0({{2, 1, 0, true}, {2, 2, 0, true}, {2, 3, 0, true},
                {2, 4, 0, true}}, 10);
            const TLogoBlobsSstPtr inplaced = f.PutL0({{3, 1, 0, false}}, 11);
            f.KeepWritersRatio(huge);
            f.KeepWritersRatio(inplaced);

            TTask task;
            AssertAction(f.Select(task, 1, true), NHullComp::ActCompactSsts);
            AssertStrategy(task.SelectStrategy, NHullComp::ESelectStrategy::Emergency);
            UNIT_ASSERT(!huge->StorageRatio.Get()->InlinableHugeDataKeep);
            const auto deleted = f.SstsToDelete(task);
            UNIT_ASSERT_VALUES_EQUAL(deleted.size(), 2u);
            UNIT_ASSERT(f.Contains(deleted, 0, huge));
            UNIT_ASSERT(f.Contains(deleted, 0, inplaced));
            UNIT_ASSERT_VALUES_EQUAL(task.Forecast.OutputChunks, 1u);
            UNIT_ASSERT_VALUES_EQUAL(task.Forecast.InputChunks, 2u);
        }

        // Fresh wrote two huge parts of a blob into one record, their locations in the SST's outbound array, and a
        // hard barrier collected everything in the SST. Rewriting it writes nothing, so it needs no chunk; whole-SST
        // deletion doesn't take Level 0.
        Y_UNIT_TEST(EmergencyLevel0RewriteOfCollectedSstWritesNothing) {
            TLevel0Hull f;
            const TLogoBlobsSstPtr sst = f.PutL0({{1, 1, 0, true, 2}, {1, 2, 0, true}}, 10);
            UNIT_ASSERT_VALUES_EQUAL(sst->Info.OutboundItems, 2u);
            f.Drop(1);

            TTask task;
            AssertAction(f.Select(task, 0, true), NHullComp::ActCompactSsts);
            AssertStrategy(task.SelectStrategy, NHullComp::ESelectStrategy::Emergency);
            UNIT_ASSERT(sst->StorageRatio.Get()->CanDeleteSst());
            const auto deleted = f.SstsToDelete(task);
            UNIT_ASSERT_VALUES_EQUAL(deleted.size(), 1u);
            UNIT_ASSERT(f.Contains(deleted, 0, sst));
            UNIT_ASSERT_VALUES_EQUAL(task.Forecast.OutputChunks, 0u);
            UNIT_ASSERT_VALUES_EQUAL(task.Forecast.InputChunks, 1u);
        }

        // A flag-only GC retry crosses a Fresh flush. Either copy can go while the
        // other survives, but the last DoNotKeep must mask the external Keep.
        struct TDuplicateDoNotKeep : TLevel0Hull {
            TRecord Marker{1, 1, 0, false, 0};

            TDuplicateDoNotKeep() {
                TIngress keep;
                keep.SetKeep(TIngress::IngressMode(GType), CollectModeKeep);
                Marker.Ingress.SetKeep(TIngress::IngressMode(GType), CollectModeDoNotKeep);
                Marker.Ingress.Merge(keep);
                PutLevel(Hull.LastLevelIdx(), {{1, 1, 0, false, 0, keep}, {2, 1, 0, false}}, 20);
                const auto ingress = TBarrierIngress::CreateFromRaw(
                    Hull.Ctx.GetHullCtx()->IngressCache->BarrierIngressValueMask);
                Hull.Ds->Barriers->PutToFresh(++Lsn, TKeyBarrier(1, 0, 1, 1, false), TMemRecBarrier(1, 1, ingress));
            }

            void CheckNextSelection(const TTask& task, const TLogoBlobsSstPtr& survivor) {
                UNIT_ASSERT(survivor->StorageRatio.Get()->CanDeleteSst());
                RunInActorContext([&] {
                    using TUtil = THullOpUtil<TKeyLogoBlob, TMemRecLogoBlob>;
                    auto& slice = Hull.Ds->LogoBlobs->CurSlice;
                    slice = TUtil::BuildSlice(Hull.Ctx.GetVCtx(), TActivationContext::AsActorContext(),
                        Hull.Ctx.GetLevelIndexSettings(), slice.Get(), task, false).NewSlice;
                });
                // Select again before the periodic ratio refresh.
                TTask next;
                AssertAction(Select(next, 0, true), NHullComp::ActNothing);
                UNIT_ASSERT_VALUES_EQUAL(survivor->StorageRatio.Get()->IndexItemsKeep, 1u);
            }
        };

        Y_UNIT_TEST(EmergencyLevel0KeepsLastDoNotKeep) {
            TDuplicateDoNotKeep f;
            const auto a = f.PutL0({f.Marker}, 10);
            const auto b = f.PutL0({f.Marker}, 11);
            TTask task;
            AssertAction(f.Select(task, 0, true), NHullComp::ActCompactSsts);
            AssertStrategy(task.SelectStrategy, NHullComp::ESelectStrategy::Emergency);
            UNIT_ASSERT(a->StorageRatio.Get()->CanDeleteSst());
            UNIT_ASSERT(b->StorageRatio.Get()->CanDeleteSst());
            const auto deleted = f.SstsToDelete(task);
            UNIT_ASSERT_VALUES_EQUAL(deleted.size(), 1u);
            UNIT_ASSERT_VALUES_EQUAL(task.Forecast.OutputChunks, 0u);

            task.CompactSsts.CompactionFinished({}, {}, {}, false);
            f.CheckNextSelection(task, f.Contains(deleted, 0, a) ? b : a);
        }

        Y_UNIT_TEST(EmergencyLevel0KeepsLastDoNotKeepAfterSortedSstDeletion) {
            TDuplicateDoNotKeep f;
            const auto sorted = f.PutLevel(0, {f.Marker}, 10);
            const auto survivor = f.PutL0({f.Marker}, 11);

            TTask task;
            AssertAction(f.Select(task, 0, true), NHullComp::ActDeleteSsts);
            AssertStrategy(task.SelectStrategy, NHullComp::ESelectStrategy::DelSst);
            UNIT_ASSERT(f.Contains(f.SstsToDelete(task), 1, sorted));
            f.CheckNextSelection(task, survivor);
        }

        Y_UNIT_TEST(EmergencyLevel0KeepsLastDoNotKeepAfterSortedSstRewrite) {
            TDuplicateDoNotKeep f;
            const TLevel0Hull::TRecord live{3, 1, 0, false}, huge{3, 2, 0, true};
            const auto sorted = f.PutLevel(0, {f.Marker, live}, 10);
            f.PutLevel(0, {huge}, 11);
            const auto survivor = f.PutL0({f.Marker}, 12);

            // Before emergency mode, pack the two sorted SSTs into one, dropping their duplicate marker.
            TTask task;
            AssertAction(f.Select(task, 1, false), NHullComp::ActCompactSsts);
            UNIT_ASSERT(f.Contains(f.SstsToDelete(task), 1, sorted));
            UNIT_ASSERT_VALUES_EQUAL(task.Forecast.InputChunks, 2u);
            UNIT_ASSERT_VALUES_EQUAL(task.Forecast.OutputChunks, 1u);
            auto output = MakeIntrusive<TTask::TOrderedLevelSegments>(f.MakeSst({live, huge}, 13));
            task.CompactSsts.CompactionFinished(std::move(output), {}, {}, false);
            f.CheckNextSelection(task, survivor);
        }

        Y_UNIT_TEST(EmergencyLevel0ReclaimsDisjointSstsWithoutSpace) {
            TLevel0Hull f;
            f.PutL0({{1, 1, 0, true}}, 10);
            f.PutL0({{1, 2, 0, true}}, 11);
            f.Drop(1);

            TTask task;
            AssertAction(f.Select(task, 0, true), NHullComp::ActCompactSsts);
            UNIT_ASSERT_VALUES_EQUAL(task.Forecast.InputChunks, 2u);
            UNIT_ASSERT_VALUES_EQUAL(task.Forecast.OutputChunks, 0u);
        }
    }

} // NKikimr
