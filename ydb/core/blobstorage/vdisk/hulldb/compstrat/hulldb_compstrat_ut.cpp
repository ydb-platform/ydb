#include "hulldb_compstrat_selector.h"
#include "hulldb_compstrat_ratio.h"
#include <util/stream/null.h>
#include <ydb/core/blobstorage/vdisk/hulldb/test/testhull_index.h>
#include <ydb/core/blobstorage/vdisk/hulldb/base/hullds_ut.h>
#include <library/cpp/testing/unittest/registar.h>

#define STR     Cnull

namespace NKikimr {

    Y_UNIT_TEST_SUITE(TBlobStorageCompStrat) {

        static constexpr ui64 ChunkSize = 128u << 20u;
        static constexpr ui32 HullCompLevel0MaxSstsAtOnce = 8u;
        static constexpr ui32 HullCompSortedPartsNum = 8u;
        static constexpr bool Level0UseDreg = true;
        using TStrategy = ::NKikimr::NHullComp::TStrategy<TKeyLogoBlob, TMemRecLogoBlob>;
        using TTask = ::NKikimr::NHullComp::TTask<TKeyLogoBlob, TMemRecLogoBlob>;
<<<<<<< HEAD
=======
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
                sst->LoadLinearIndex(index);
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
>>>>>>> b7cc08453c4 (Move extended VDisk counters to a dedicated monitoring service (#62306))


        Y_UNIT_TEST(Test1) {
            STR << "Building LevelIndex\n";
            TIntrusivePtr<THullDs> ds = NTest::GenerateDs_17Level_Logs();
            STR << "Taking Snapshot\n";
            auto snap = ds->GetIndexSnapshot();


            // calculate storage ratio
            TIntrusivePtr<TBarriersSnapshot::TBarriersEssence> barriersEssence =
                snap.BarriersSnap.CreateEssence(snap.HullCtx);
            NHullComp::TStrategyStorageRatio<TKeyLogoBlob, TMemRecLogoBlob>
                (snap.HullCtx, snap.LogoBlobsSnap, std::move(barriersEssence), true).Work();

            snap.LogoBlobsSnap.Output(STR);
            STR << "\n";


            STR << "Building Boundaries\n";
            NHullComp::TBoundariesConstPtr boundaries(new NHullComp::TBoundaries(ChunkSize,
                        HullCompLevel0MaxSstsAtOnce, HullCompSortedPartsNum, Level0UseDreg));

            STR << "Selecting Strategy\n";
            TTask task;
            NHullComp::TSelectorParams params = {boundaries, 1.0, TInstant::Seconds(0), {}};
            TStrategy strategy(snap.HullCtx, params, std::move(snap.LogoBlobsSnap), std::move(snap.BarriersSnap),
                    &task, true);
            auto action = strategy.Select();
            STR << "action = " << NHullComp::ActionToStr(action) << "\n";
        }

    }

} // NKikimr
