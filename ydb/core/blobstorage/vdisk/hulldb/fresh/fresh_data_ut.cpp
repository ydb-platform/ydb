#include "fresh_data.h"
#include "fresh_datasnap.h"
#include <ydb/core/blobstorage/vdisk/hulldb/base/hullds_ut.h>
#include <ydb/core/blobstorage/vdisk/hulldb/base/blobstorage_blob.h>
#include <ydb/core/blobstorage/vdisk/hulldb/base/hullbase_logoblob.h>
#include <library/cpp/testing/unittest/registar.h>

#include <util/stream/null.h>

#include <algorithm>
#include <tuple>

// change to Cerr if you want logging
#define STR Cnull

namespace NKikimr {

    static std::shared_ptr<TRopeArena> Arena = std::make_shared<TRopeArena>(&TRopeArenaBackend::Allocate);

    Y_UNIT_TEST_SUITE(TBlobStorageHullFresh) {

        ////////////////////////////////////////////////////////////////////////////////////////
        // Definitions
        ////////////////////////////////////////////////////////////////////////////////////////
        typedef TFreshData<TKeyLogoBlob, TMemRecLogoBlob> TFreshData;
        typedef std::shared_ptr<TFreshData> TFreshDataPtr;
        static const ui32 ChunkSize = 8u << 20u;
        static const ui32 Level0MaxSstsAtOnce = 8u;
        static const ui32 BufSize = 64u << 20u;
        static const ui64 CompThreshold = 8u << 20u;
        static const ui32 CompWorthReadSize = 2u << 20u;
        static const TDuration HistoryWindow = TDuration::Minutes(10);
        static const ui64 HistoryBuckets = 10u;
        static const char Data[] = "hello";
        static TTestContexts TestCtx(ChunkSize, CompWorthReadSize);

        TLevelIndexSettings GetLevelIndexSetting() {
            static TLevelIndexSettings settings(TestCtx.GetHullCtx(),
                    Level0MaxSstsAtOnce, BufSize, CompThreshold, HistoryWindow, HistoryBuckets, false, false);
            return settings;
        }

        ////////////////////////////////////////////////////////////////////////////////////////
        // Generate different datasets
        ////////////////////////////////////////////////////////////////////////////////////////

        // Simple dataset
        struct TDatasetSimple {
            TLogoBlobID LogoBlob1;
            TLogoBlobID LogoBlob2;
            TLogoBlobID LogoBlob3;
            TMemRecLogoBlob MemRec1;
            TMemRecLogoBlob MemRec2;
            TMemRecLogoBlob MemRec3;
            TFreshDataPtr Fresh;

            std::unique_ptr<TFreshData::TFreshDataSnapshot> Snap3;
            std::unique_ptr<TFreshData::TFreshDataSnapshot> Snap10;

            TDatasetSimple() {
                LogoBlob1 = TLogoBlobID(0, 1, 1, 0, sizeof(Data), 0, 1);
                LogoBlob2 = TLogoBlobID(0, 1, 2, 0, sizeof(Data), 0, 1);
                LogoBlob3 = TLogoBlobID(0, 2, 1, 0, sizeof(Data), 0, 1);

                Fresh = std::make_shared<TFreshData>(GetLevelIndexSetting(), CreateDefaultTimeProvider(), Arena);

                // several puts
                PutToFresh(1, LogoBlob1);
                PutToFresh(2, LogoBlob2);
                PutToFresh(3, LogoBlob3);

                Snap3 = std::make_unique<TFreshData::TFreshDataSnapshot>(Fresh->GetSnapshot());
                Snap10 = std::make_unique<TFreshData::TFreshDataSnapshot>(Fresh->GetSnapshot());
            }

            void PutToFresh(ui64 lsn, const TLogoBlobID &key) {
                TRope buffer(Data);
                Fresh->PutLogoBlobWithData(lsn, TKeyLogoBlob(key), key.PartId(), TIngress(), std::move(buffer), std::nullopt);
            }
        };

        TDatasetSimple DsSimple;

        // Simple dataset, put 2 times with different lsns
        struct TDatasetSimple2Times : public TDatasetSimple {
            TDatasetSimple2Times()
                : TDatasetSimple()
            {
                PutToFresh(5, LogoBlob1);
                PutToFresh(6, LogoBlob2);
                PutToFresh(7, LogoBlob3);
                Snap10 = std::make_unique<TFreshData::TFreshDataSnapshot>(Fresh->GetSnapshot());
            }
        };

        TDatasetSimple2Times DsSimple2Times;


        ////////////////////////////////////////////////////////////////////////////////////////
        // Test SimpleForward
        ////////////////////////////////////////////////////////////////////////////////////////
        Y_UNIT_TEST(SimpleForward) {
            const TFreshData::TFreshDataSnapshot &snapshot = *DsSimple.Snap3;
            THullCtxPtr hullCtx = TestCtx.GetHullCtx();
            TFreshData::TFreshDataSnapshot::TForwardIterator it(hullCtx, &snapshot);

            it.Seek(DsSimple.LogoBlob1);
            UNIT_ASSERT_EQUAL(it.GetCurKey(), DsSimple.LogoBlob1);
            it.Next();
            UNIT_ASSERT(it.Valid());
            UNIT_ASSERT_EQUAL(it.GetCurKey(), DsSimple.LogoBlob2);
            it.Next();
            UNIT_ASSERT(it.Valid());
            UNIT_ASSERT_EQUAL(it.GetCurKey(), DsSimple.LogoBlob3);
            it.Next();
            UNIT_ASSERT(!it.Valid());
        }


        ////////////////////////////////////////////////////////////////////////////////////////
        // Test Simple2TimesBackward
        ////////////////////////////////////////////////////////////////////////////////////////
        template <class TDataset>
        void SimpleBackwardEnd(TDataset &ds) {
            const TFreshData::TFreshDataSnapshot &snapshot = *ds.Snap10;
            THullCtxPtr hullCtx = TestCtx.GetHullCtx();
            TFreshData::TFreshDataSnapshot::TBackwardIterator it(hullCtx, &snapshot);

            TLogoBlobID last(0, 4294967295, 4294967295, 0,
                TLogoBlobID::MaxBlobSize, TLogoBlobID::MaxCookie, TLogoBlobID::MaxPartId);
            /*
            it.Seek(last);
            while (!it.Empty()) {
                fprintf(stderr, "%s\n", ~it.GetCurKey().ToString());
                it.Prev();
            }
            */

            it.Seek(last);
            UNIT_ASSERT(it.Valid());
            UNIT_ASSERT_EQUAL(it.GetCurKey(), ds.LogoBlob3);
            it.Prev();
            UNIT_ASSERT(it.Valid());
            UNIT_ASSERT_EQUAL(it.GetCurKey(), ds.LogoBlob2);
            it.Prev();
            UNIT_ASSERT(it.Valid());
            UNIT_ASSERT_EQUAL(it.GetCurKey(), ds.LogoBlob1);
            it.Prev();
            UNIT_ASSERT(!it.Valid());
        }

        template <class TDataset>
        void SimpleBackwardMiddle(TDataset &ds) {
            const TFreshData::TFreshDataSnapshot &snapshot = *ds.Snap10;
            THullCtxPtr hullCtx = TestCtx.GetHullCtx();
            TFreshData::TFreshDataSnapshot::TBackwardIterator it(hullCtx, &snapshot);

            TLogoBlobID last(0, 1, 2, 0,
                TLogoBlobID::MaxBlobSize, TLogoBlobID::MaxCookie, TLogoBlobID::MaxPartId);
/*
            it.Seek(last);
            while (!it.Empty()) {
                fprintf(stderr, "%s\n", ~it.GetCurKey().ToString());
                it.Prev();
            }
*/
            it.Seek(last);
            UNIT_ASSERT(it.Valid());
            UNIT_ASSERT_EQUAL(it.GetCurKey(), ds.LogoBlob2);
            it.Prev();
            UNIT_ASSERT(it.Valid());
            UNIT_ASSERT_EQUAL(it.GetCurKey(), ds.LogoBlob1);
            it.Prev();
            UNIT_ASSERT(!it.Valid());
        }


        Y_UNIT_TEST(SimpleBackwardEnd) {
            SimpleBackwardEnd<TDatasetSimple>(DsSimple);
        }

        Y_UNIT_TEST(SimpleBackWardEnd2Times) {
            SimpleBackwardEnd<TDatasetSimple2Times>(DsSimple2Times);
        }

        Y_UNIT_TEST(SimpleBackwardMiddle) {
            SimpleBackwardMiddle<TDatasetSimple>(DsSimple);
        }

        Y_UNIT_TEST(SimpleBackWardMiddle2Times) {
            SimpleBackwardMiddle<TDatasetSimple2Times>(DsSimple2Times);
        }

        Y_UNIT_TEST(SolomonStandCrash) {
            TFreshDataPtr fresh(new TFreshData(GetLevelIndexSetting(),
                CreateDefaultTimeProvider(), Arena));

            auto putFunc = [] (TFreshDataPtr fresh, ui64 tabletID, ui32 gen, ui32 step, ui64 lsn) {
                TMemRecLogoBlob memRec;
                memRec.SetNoBlob();
                TKeyLogoBlob id(TLogoBlobID(tabletID, gen, step, 0, 0, 0));
                fresh->Put(lsn, id, memRec);
            };

            using namespace std::placeholders;
            auto concretePut = std::bind(putFunc, fresh, 0x100100000010003ul, 2, _1, _2);

            concretePut(22744, 2360767588ul);
            concretePut(22745, 2360767589ul);
            concretePut(22746, 2360767590ul);
            concretePut(22747, 2360767591ul);
            concretePut(22748, 2360767592ul);
            concretePut(22749, 2360767593ul);

            TFreshData::TFreshDataSnapshot snapshot = fresh->GetSnapshot();
            THullCtxPtr hullCtx = TestCtx.GetHullCtx();
            TFreshData::TFreshDataSnapshot::TForwardIterator it(hullCtx, &snapshot);
            TLogoBlobID f(0x100100000010003ul, 2u, 22744u, 0, 0, 0);
            it.Seek(f);
            UNIT_ASSERT_VALUES_EQUAL(it.GetCurKey().ToString(), "[72075186224037891:2:22744:0:0:0:0]");
        }

        Y_UNIT_TEST(Perf) {
            TFreshDataPtr fresh(new TFreshData(GetLevelIndexSetting(), CreateDefaultTimeProvider(), Arena));

            using TIdxKey = TFreshIndex<TKeyLogoBlob, TMemRecLogoBlob>::TIdxKey;
            UNIT_ASSERT_VALUES_EQUAL(bool(TTypeTraits<TKeyLogoBlob>::IsPod), true);
            UNIT_ASSERT_VALUES_EQUAL(bool(TTypeTraits<TKeyLogoBlob>::IsPod), true);
            UNIT_ASSERT_VALUES_EQUAL(bool(TTypeTraits<TIdxKey>::IsPod), true);

            {
                TInstant dataStart = TAppData::TimeProvider->Now();
                ui64 tabletId = 0x100100000010003ul;
                ui32 gen = 5;
                TMemRecLogoBlob memRec;
                memRec.SetNoBlob();
                for (ui32 i = 1; i < 5000000; i++) {
                    ui64 lsn = i;
                    ui32 step = i;
                    TKeyLogoBlob id(TLogoBlobID(tabletId, gen, step, 0, 0, 0));
                    fresh->Put(lsn, id, memRec);
                }
                TInstant dataStop = TAppData::TimeProvider->Now();
                STR << "Load data: " << (dataStop - dataStart).ToString() << "\n";
            }

            {
                TInstant delStart = TAppData::TimeProvider->Now();
                fresh.reset();
                TInstant delStop = TAppData::TimeProvider->Now();
                STR << "Data delete: " << (delStop - delStart).ToString() << "\n";
            }
        }


        //////////////////////////////////////////////////////////////////////////////////////////
        //////////////////////////////////////////////////////////////////////////////////////////
        //////////////////////////////////////////////////////////////////////////////////////////
        //////////////////////////////////////////////////////////////////////////////////////////
        //////////////////////////////////////////////////////////////////////////////////////////
        //////////////////////////////////////////////////////////////////////////////////////////
        //////////////////////////////////////////////////////////////////////////////////////////
        //////////////////////////////////////////////////////////////////////////////////////////
        //////////////////////////////////////////////////////////////////////////////////////////
        class TDataGenerator {
        public:
            TLogoBlobID Next() {
                TTabletState &state = Vec[Pos];
                Pos = ++Pos % Vec.size();
                TLogoBlobID id(state.TabletId, state.Gen, ++state.Step, 0, 0, 0);
                return id;
            }

            // put every n th record into sample keys
            static TVector<TLogoBlobID> GenerateSampleKeys(ui64 total, ui64 n) {
                TVector<TLogoBlobID> sample;
                sample.reserve(total / n);
                TDataGenerator gen;
                for (ui64 i = 0; i < total; ++i) {
                    auto id = gen.Next();
                    if (i % n == 0) {
                        sample.push_back(id);
                    }
                }
                return sample;
            }

        private:
            struct TTabletState {
                ui64 TabletId;
                ui32 Gen;
                ui32 Step;
            };

            TVector<TTabletState> Vec = {
                {100, 5, 1},
                {200, 10, 1},
                {300, 15, 1},
                {400, 20, 1},
                {500, 25, 1},
                {600, 30, 1},
                {700, 35, 1},
                {800, 40, 1},
                {900, 45, 1}
            };
            ui32 Pos = 0;
        };


        struct TCreateAppendixCtx {
            ::NMonitoring::TDynamicCounters DynCounters;
            TMemoryConsumer MemConsumer;
            TMemRecLogoBlob MemRec;

            TCreateAppendixCtx()
                : MemConsumer(DynCounters.GetSubgroup("subsystem", "memhull")->GetCounter("MemTotal:FreshIndex"))
            {
                MemRec.SetNoBlob();
            }
        };

        auto CreateAppendix(ui64 elems, TCreateAppendixCtx &ctx, TDataGenerator &generator) {
            TVector<TLogoBlobID> vec;
            vec.reserve(elems);
            for (ui64 i = 0; i < elems; ++i) {
                vec.push_back(generator.Next());
            }
            std::sort(vec.begin(), vec.end());

            auto result = std::make_shared<TFreshAppendix<TKeyLogoBlob, TMemRecLogoBlob>>(ctx.MemConsumer);
            result->Reserve(elems);
            for (const auto x : vec) {
                result->Add(TKeyLogoBlob(x), ctx.MemRec);
            }
            return result;
        }


        class TFreshBuilder {
            const ui64 Elems;
            const ui64 AppendixBatchSize;
            const bool AppendixCompaction;
            // take snapshot at this element
            const ui64 SnapshotCutoffLsn;

            static ui64 CalculateSnapshotCutoffLsn(ui64 elems, ui64 appendixBatchSize, ui64 percentValidLsns) {
                ui64 e = elems * 100 / percentValidLsns;
                // round it up to appendixBatchSize
                bool up = !!(e % appendixBatchSize);
                return (e / appendixBatchSize + ui64(up)) * appendixBatchSize;
            }

        public:
            struct TFreshPlusNthSnap {
                // built fresh data
                TFreshDataPtr FreshData;
                // fresh data snapshot at nth percent
                std::unique_ptr<TFreshData::TFreshDataSnapshot> SnapPercent;
            };

            TFreshBuilder(ui64 elems, ui64 appendixBatchSize, bool appendixCompaction, ui64 percentValidLsns)
                : Elems(elems)
                , AppendixBatchSize(appendixBatchSize)
                , AppendixCompaction(appendixCompaction)
                , SnapshotCutoffLsn(CalculateSnapshotCutoffLsn(elems, appendixBatchSize, percentValidLsns))
            {}

            TFreshPlusNthSnap BuildFreshFromAppendix() {
                TFreshPlusNthSnap result;
                TInstant startTime = TAppData::TimeProvider->Now();
                TFreshDataPtr fresh(new TFreshData(GetLevelIndexSetting(), CreateDefaultTimeProvider(), Arena));
                result.FreshData = fresh;
                TCreateAppendixCtx ctx;
                TDataGenerator dataGenerator;
                ui64 lsn = 1000;
                ui64 elems = 0;
                while (elems < Elems) {
                    ui64 batch = Min(AppendixBatchSize, Elems - elems);
                    auto a = CreateAppendix(batch, ctx, dataGenerator);
                    fresh->PutAppendix(std::move(a), lsn, lsn + batch - 1);
                    if (AppendixCompaction) {
                        auto job = fresh->CompactAppendix();
                        if (!job.Empty()) {
                            //STR << "CompactAppendix job\n";
                            job.Work();
                            fresh->ApplyAppendixCompactionResult(std::move(job));
                        }
                    }
                    lsn += batch;
                    elems += batch;

                    // take snapshot
                    if (elems == SnapshotCutoffLsn) {
                        result.SnapPercent = std::make_unique<TFreshData::TFreshDataSnapshot>(fresh->GetSnapshot());
                    }
                }
                if (!result.SnapPercent) {
                    result.SnapPercent = std::make_unique<TFreshData::TFreshDataSnapshot>(fresh->GetSnapshot());
                }
                TInstant stopTime = TAppData::TimeProvider->Now();
                STR << "Build Fresh from Appendix(compact="<< AppendixCompaction <<"): "
                    << (stopTime - startTime).ToString() << "\n";
                return result;
            }

            TFreshPlusNthSnap BuildFreshFromPuts() {
                TFreshPlusNthSnap result;
                TInstant startTime = TAppData::TimeProvider->Now();
                TFreshDataPtr fresh(new TFreshData(GetLevelIndexSetting(), CreateDefaultTimeProvider(), Arena));
                result.FreshData = fresh;
                TCreateAppendixCtx ctx;
                TDataGenerator dataGenerator;

                ui64 lsn = 1000;
                for (ui64 elems = 0; elems < Elems; ++elems) {
                    fresh->Put(lsn++, TKeyLogoBlob(dataGenerator.Next()), ctx.MemRec);
                    // take snapshot
                    if (elems == SnapshotCutoffLsn) {
                        result.SnapPercent = std::make_unique<TFreshData::TFreshDataSnapshot>(fresh->GetSnapshot());
                    }
                }
                if (!result.SnapPercent) {
                    result.SnapPercent = std::make_unique<TFreshData::TFreshDataSnapshot>(fresh->GetSnapshot());
                }

                TInstant stopTime = TAppData::TimeProvider->Now();
                STR << "Build Fresh from Puts:                " << (stopTime - startTime).ToString() << "\n";
                return result;
            }
        };

        TVector<TLogoBlobID> ForwardIteratorsBenchmark(
                const char *description,
                TFreshData::TFreshDataSnapshot &snap,
                const TVector<TLogoBlobID> &sampleKeys) {
            THullCtxPtr hullCtx = TestCtx.GetHullCtx();
            TVector<TLogoBlobID> result;
            result.reserve(sampleKeys.size() * 10);

            // forward iterators benchmark
            TInstant startTime = TAppData::TimeProvider->Now();
            TFreshData::TFreshDataSnapshot::TForwardIterator it(hullCtx, &snap);
            for (const auto &x : sampleKeys) {
                it.Seek(x);
                for (int i = 0; i < 10 && it.Valid(); ++i) {
                    result.push_back(it.GetCurKey().LogoBlobID());
                    it.Next();
                }
            }
            TInstant stopTime = TAppData::TimeProvider->Now();
            STR << "ForwardIteratorsBenchmark(" << description << "): "
                << (stopTime - startTime).ToString() << "\n";
            return result;
        }

        TVector<TLogoBlobID> BackwardIteratorsBenchmark(
                const char *description,
                TFreshData::TFreshDataSnapshot &snap,
                const TVector<TLogoBlobID> &sampleKeys) {
            THullCtxPtr hullCtx = TestCtx.GetHullCtx();
            TVector<TLogoBlobID> result;
            result.reserve(sampleKeys.size() * 10);

            // backward iterators benchmark
            TInstant startTime = TAppData::TimeProvider->Now();
            TFreshData::TFreshDataSnapshot::TBackwardIterator it(hullCtx, &snap);
            for (const auto &x : sampleKeys) {
                it.Seek(x);
                for (int i = 0; i < 10 && it.Valid(); ++i) {
                    result.push_back(it.GetCurKey().LogoBlobID());
                    it.Prev();
                }
            }
            TInstant stopTime = TAppData::TimeProvider->Now();
            STR << "BackwardIteratorsBenchmark(" << description << "): "
                << (stopTime - startTime).ToString() << "\n";
            return result;
        }

        // total -- total elements in fresh
        // nth -- take every nth key for iterator test
        // percentValidLsns -- percent (0-100) of records are valid for lsn snaphsot was taken
        void RunTest(ui64 total, ui64 nth, ui64 percentValidLsns) {
            STR << "################### total=" << total << " nth=" << nth << " percent=" << percentValidLsns << "%\n";
            TFreshBuilder::TFreshPlusNthSnap pureFresh;
            TFreshBuilder::TFreshPlusNthSnap appFreshCompaction;
            TFreshBuilder::TFreshPlusNthSnap appFreshNoCompaction;

            {
                TFreshBuilder builder(total, 1000, true, percentValidLsns);
                appFreshCompaction = builder.BuildFreshFromAppendix();
                pureFresh = builder.BuildFreshFromPuts();
            }
            {
                TFreshBuilder builder(total, 1000, false, percentValidLsns);
                appFreshNoCompaction = builder.BuildFreshFromAppendix();
            }

            TVector<TLogoBlobID> sampleKeys = TDataGenerator::GenerateSampleKeys(total, nth);


            auto forwPure = ForwardIteratorsBenchmark("           pureFresh", *pureFresh.SnapPercent, sampleKeys);
            auto forwAComp = ForwardIteratorsBenchmark("  appFreshCompaction", *appFreshCompaction.SnapPercent, sampleKeys);
            auto forwANComp = ForwardIteratorsBenchmark("appFreshNoCompaction", *appFreshNoCompaction.SnapPercent, sampleKeys);
            UNIT_ASSERT(forwPure == forwAComp && forwPure == forwANComp);

            auto backPure = BackwardIteratorsBenchmark("           pureFresh", *pureFresh.SnapPercent, sampleKeys);
            auto backAComp = BackwardIteratorsBenchmark("  appFreshCompaction", *appFreshCompaction.SnapPercent, sampleKeys);
            auto backANComp = BackwardIteratorsBenchmark("appFreshNoCompaction", *appFreshNoCompaction.SnapPercent, sampleKeys);
            UNIT_ASSERT(backPure == backAComp && backPure == backANComp);
            STR << "\n";
        }

        Y_UNIT_TEST(AppendixPerf) {
            ui64 total = 300000;
            RunTest(total, 100, 100);
            RunTest(total, 100, 10);

            total = 1000000;
            RunTest(total, 100, 100);
            RunTest(total, 100, 10);
        }

        Y_UNIT_TEST(AppendixPerf_Tune) {
            RunTest(300000, 100, 100);
        }
    }

    Y_UNIT_TEST_SUITE(TFreshRetiredIndexes) {

        auto Describe(const TMemRecLogoBlob& rec) {
            TDiskPart location;
            if (rec.GetType() == TBlobType::MemBlob) {
                UNIT_ASSERT_VALUES_EQUAL(rec.GetMemData().BufferId, 0);
            } else {
                TDiskDataExtractor extractor;
                location = rec.GetDiskData(&extractor, nullptr)->SwearOne();
            }
            return std::tuple(rec.GetIngress().Raw(), rec.GetType(), rec.DataSize(), location);
        }

        ui32 Describe(const TMemRecBlock& rec) {
            return rec.BlockedGeneration;
        }

        auto Describe(const TMemRecBarrier& rec) {
            return std::tuple(rec.CollectGen, rec.CollectStep, rec.Ingress.Raw());
        }

        template <class TKey, class TMemRec>
        struct TVersionMerger {
            using TVersion = std::tuple<TKey, ui64, decltype(Describe(std::declval<TMemRec>()))>;
            TVector<TVersion> Versions;

            static constexpr bool HaveToMergeData() { return false; }

            void AddFromFresh(const TMemRec& rec, const TRope* data, const TKey& key, ui64 lsn) {
                UNIT_ASSERT(!data);
                Versions.emplace_back(key, lsn, Describe(rec));
            }
        };

        template <class TKey, class TMemRec, class TIterator>
        auto ScanFrom(TIterator& it) {
            TVersionMerger<TKey, TMemRec> merger;
            while (it.Valid()) {
                it.PutToMergerAndAdvance(&merger);
            }
            return merger.Versions;
        }

        template <bool Forward, class TKey, class TMemRec>
        auto Scan(const THullCtxPtr& hullCtx, const TFreshDataSnapshot<TKey, TMemRec>& snap, const TKey& seek) {
            using TSnapshot = TFreshDataSnapshot<TKey, TMemRec>;
            using TIterator = std::conditional_t<Forward, typename TSnapshot::TForwardIterator,
                typename TSnapshot::TBackwardIterator>;
            TIterator it(hullCtx, &snap);
            it.Seek(seek);
            return ScanFrom<TKey, TMemRec>(it);
        }

        struct TLogoBlobFreshFixture {
            TTestContexts Contexts;
            THullCtxPtr HullCtx = Contexts.GetHullCtx();
            NMonitoring::TDynamicCounters::TCounterPtr IndexBytes = HullCtx->VCtx->FreshIndex.GetCounter();
            TFreshData<TKeyLogoBlob, TMemRecLogoBlob> Fresh;

            const TLevelIndexSettings& ConfigureFresh(bool enableBTree) {
                HullCtx->VCfg->UseFreshLogoBlobBTree = enableBTree;
                return Contexts.GetLevelIndexSettings();
            }

            explicit TLogoBlobFreshFixture(bool enableBTree)
                : Fresh(ConfigureFresh(enableBTree), CreateDefaultTimeProvider(), Arena)
            {}

            i64 RetireFresh() {
                UNIT_ASSERT(Fresh.NeedsCompaction(0, true));
                auto old = Fresh.FindSegmentForCompaction();
                const i64 beforeRetirement = IndexBytes->Val();
                Fresh.CompactionSstCreated(std::move(old));
                Fresh.CompactionFinished();
                return IndexBytes->Val() - beforeRetirement;
            }
        };

        struct TLogoBlobDataMerger {
            using TPayload = std::tuple<TKeyLogoBlob, ui64, TString>;
            TBlobStorageGroupType GroupType;
            TVector<TPayload> Payloads;

            static constexpr bool HaveToMergeData() { return true; }

            void AddFromFresh(const TMemRecLogoBlob& rec, const TRope* data, const TKeyLogoBlob& key, ui64 lsn) {
                if (rec.GetType() == TBlobType::MemBlob) {
                    UNIT_ASSERT(data);
                    const TDiskBlob blob(data, rec.GetLocalParts(GroupType), GroupType, key.LogoBlobID());
                    TRope holder;
                    Payloads.emplace_back(key, lsn, blob.GetPart(0, &holder).ConvertToString());
                } else {
                    UNIT_ASSERT(!data);
                    Payloads.emplace_back(key, lsn, TString());
                }
            }
        };

        void CheckLogoBlobVisibilityAndReclamation(bool enableBTree) {
            TLogoBlobFreshFixture env(enableBTree);
            const auto checkBackend = [&] {
                TStringStream html;
                env.Fresh.OutputHtml(html);
                UNIT_ASSERT_STRING_CONTAINS(html.Str(), enableBTree ? "B+ tree" : "SkipList");
            };
            checkBackend();
            const auto& groupType = env.HullCtx->VCtx->Top->GType;
            const auto dataBytes = env.HullCtx->VCtx->FreshData.GetCounter();
            const i64 dataBaseline = dataBytes->Val();
            const i64 indexBaseline = env.IndexBytes->Val();

            const TLogoBlobID first(10, 1, 1, 0, 4096, 0);
            const TLogoBlobID later(10, 1, 2, 0, 4096, 0);
            const TKeyLogoBlob firstKey(first);
            const TKeyLogoBlob laterKey(later);
            const TKeyLogoBlob hugeKey(TLogoBlobID(20, 1, 1, 0, 1 << 20, 0));
            const TKeyLogoBlob prefixGap(TLogoBlobID(15, 1, 1, 0, 4096, 0));
            const auto localPart = NMatrix::TVectorType::MakeOneHot(0, groupType.TotalPartCount());
            const TIngress firstIngress = TIngress().ReplaceLocal(groupType, localPart);
            TIngress keepIngress;
            keepIngress.SetKeep(TIngress::IngressMode(groupType), CollectModeKeep);
            const ui32 partSize = groupType.PartSize(TLogoBlobID(first, 1));
            const TString original(partSize, 'a');
            env.Fresh.PutLogoBlobWithData(1, firstKey, 1, firstIngress, TRope(original), std::nullopt);

            constexpr ui32 fillerCount = 192;
            for (ui32 i = 0; i < fillerCount; ++i) {
                env.Fresh.Put(i + 2, TKeyLogoBlob(TLogoBlobID(10, 1, i + 4, 0, 1, 0)), TMemRecLogoBlob());
            }
            const TDiskPart hugeLocation(17, 128, groupType.PartSize(TLogoBlobID(hugeKey.LogoBlobID(), 1)));
            TMemRecLogoBlob hugeRec(firstIngress);
            hugeRec.SetHugeBlob(hugeLocation);
            env.Fresh.Put(fillerCount + 2, hugeKey, hugeRec);
            auto a = env.Fresh.GetSnapshot(EFreshSnapshot::Index);
            auto firstData = env.Fresh.GetSnapshot();

            const ui64 secondLsn = fillerCount + 3;
            const TMemRecLogoBlob keepRec(keepIngress);
            env.Fresh.Put(secondLsn, firstKey, keepRec);
            auto b = env.Fresh.GetSnapshot(EFreshSnapshot::Index);
            auto secondData = env.Fresh.GetSnapshot();
            auto bCopy = b;
            b.Destroy();
            b = std::move(bCopy);

            env.Fresh.PutLogoBlobWithData(secondLsn + 1, laterKey, 1, firstIngress, TRope(TString(partSize, 'c')), std::nullopt);
            auto newer = env.Fresh.GetSnapshot(EFreshSnapshot::Index);
            const auto newerRecords = Scan<true>(env.HullCtx, newer, laterKey);
            UNIT_ASSERT_VALUES_EQUAL(newerRecords.size(), fillerCount + 2);
            UNIT_ASSERT_EQUAL(std::get<0>(newerRecords.front()), laterKey);
            UNIT_ASSERT_VALUES_EQUAL(std::get<1>(newerRecords.front()), secondLsn + 1);
            newer.Destroy();
            for (ui32 i = 0; i < 128; ++i) {
                const TKeyLogoBlob key(TLogoBlobID(30 + i % 4, 1, 1 + i / 4, 0, 1, 0));
                env.Fresh.Put(secondLsn + 2 + i, key, TMemRecLogoBlob());
            }

            const auto scanBoth = [&](const auto& snap) {
                return std::pair{Scan<true>(env.HullCtx, snap, firstKey), Scan<false>(env.HullCtx, snap, TKeyLogoBlob::Inf())};
            };
            const auto beforeA = scanBoth(a);
            const auto beforeB = scanBoth(b);
            TMemRecLogoBlob inlineRec(firstIngress);
            const ui32 storedSize = partSize + TDiskBlob::GetBlobHeaderSize(env.HullCtx->VCfg->BlobHeaderMode);
            inlineRec.SetMemBlob(0, storedSize);
            const auto firstVersion = std::tuple(firstKey, ui64(1), Describe(inlineRec));
            const auto secondVersion = std::tuple(firstKey, secondLsn, Describe(keepRec));
            const auto hugeVersion = std::tuple(hugeKey, ui64(fillerCount + 2), Describe(hugeRec));
            UNIT_ASSERT_VALUES_EQUAL(beforeA.first.size(), fillerCount + 2);
            UNIT_ASSERT_VALUES_EQUAL(beforeB.first.size(), fillerCount + 3);
            UNIT_ASSERT_EQUAL(beforeA.first.front(), firstVersion);
            UNIT_ASSERT_EQUAL(beforeB.first[0], firstVersion);
            UNIT_ASSERT_EQUAL(beforeB.first[1], secondVersion);
            UNIT_ASSERT_EQUAL(beforeB.first.back(), hugeVersion);
            UNIT_ASSERT_EQUAL(beforeA.second.back(), firstVersion);
            UNIT_ASSERT_EQUAL(beforeB.second.at(beforeB.second.size() - 2), firstVersion);
            UNIT_ASSERT_EQUAL(beforeB.second.back(), secondVersion);

            UNIT_ASSERT(env.Fresh.NeedsCompaction(0, true));
            auto old = env.Fresh.FindSegmentForCompaction();
            TSet<TDiskPart> hugeBlobs;
            old->GetHugeBlobs(hugeBlobs);
            UNIT_ASSERT_EQUAL(hugeBlobs, (TSet<TDiskPart>{hugeLocation}));
            hugeBlobs.clear();
            env.Fresh.ForEachHugeBlob([&](const TDiskPart& part) { hugeBlobs.insert(part); });
            UNIT_ASSERT_EQUAL(hugeBlobs, (TSet<TDiskPart>{hugeLocation}));
            TSet<TChunkIdx> ownedChunks;
            env.Fresh.GetOwnedChunks(ownedChunks);
            UNIT_ASSERT_EQUAL(ownedChunks, (TSet<TChunkIdx>{hugeLocation.ChunkIdx}));
            env.Fresh.CompactionSstCreated(std::move(old));
            UNIT_ASSERT_VALUES_EQUAL(env.Fresh.GetFirstLsnToKeep(), 1);
            env.Fresh.CompactionFinished();
            UNIT_ASSERT_VALUES_EQUAL(env.Fresh.GetFirstLsnToKeep(), Max<ui64>());
            UNIT_ASSERT(!env.Fresh.CompactionInProgress());
            checkBackend();

            const i64 retainedData = dataBytes->Val() - dataBaseline;
            const i64 liveIndexBytes = env.IndexBytes->Val() - indexBaseline;
            UNIT_ASSERT_VALUES_EQUAL(retainedData, partSize * 2);
            using TSnapshot = TFreshDataSnapshot<TKeyLogoBlob, TMemRecLogoBlob>;
            const auto readFirstKey = [&](auto& reader) {
                reader.Seek(firstKey);
                UNIT_ASSERT(reader.Valid());
                TLogoBlobDataMerger merger{groupType, {}};
                reader.PutToMergerAndAdvance(&merger);
                return merger.Payloads;
            };
            const TVector<TLogoBlobDataMerger::TPayload> firstPayload{std::tuple(firstKey, ui64(1), original)};
            auto bothPayloads = firstPayload;
            bothPayloads.emplace_back(firstKey, secondLsn, TString());
            for (const auto* snapshot : {&firstData, &secondData}) {
                const auto& expected = snapshot == &firstData ? firstPayload : bothPayloads;
                TSnapshot::TForwardIterator forward(env.HullCtx, snapshot);
                TSnapshot::TBackwardIterator backward(env.HullCtx, snapshot);
                UNIT_ASSERT_EQUAL(readFirstKey(forward), expected);
                UNIT_ASSERT_EQUAL(readFirstKey(backward), expected);
            }

            i64 overlapIndexBytes;
            {
                TSnapshot::TForwardIterator pinned(env.HullCtx, &a);
                pinned.Seek(TKeyLogoBlob::First());
                auto pinnedCopy = pinned;
                firstData.Destroy();
                UNIT_ASSERT_VALUES_EQUAL(dataBytes->Val() - dataBaseline, retainedData);
                secondData.Destroy();
                overlapIndexBytes = env.IndexBytes->Val() - indexBaseline;
                UNIT_ASSERT_VALUES_EQUAL(dataBytes->Val(), dataBaseline);
                const auto packedA = scanBoth(a);
                UNIT_ASSERT_EQUAL(packedA, beforeA);
                UNIT_ASSERT_EQUAL(scanBoth(b), beforeB);

                // Reuse a cached position for an inline record after the ropes are gone.
                pinnedCopy.Seek(firstKey);
                TVersionMerger<TKeyLogoBlob, TMemRecLogoBlob> cached;
                pinnedCopy.PutToMergerAndAdvance(&cached);
                UNIT_ASSERT_VALUES_EQUAL(cached.Versions.size(), 1);
                UNIT_ASSERT_EQUAL(cached.Versions.front(), packedA.first.front());
                const auto packed = Scan<true>(env.HullCtx, a, prefixGap);
                UNIT_ASSERT_VALUES_EQUAL(packed.size(), 1);
                UNIT_ASSERT_EQUAL(packed.front(), hugeVersion);
                const auto backward = Scan<false>(env.HullCtx, a, laterKey);
                UNIT_ASSERT_VALUES_EQUAL(backward.size(), 1);
                UNIT_ASSERT_EQUAL(backward.front(), firstVersion);
            }

            const i64 packedBytes = env.IndexBytes->Val() - indexBaseline;
            UNIT_ASSERT_VALUES_EQUAL(overlapIndexBytes, liveIndexBytes + packedBytes);
            UNIT_ASSERT_LT(packedBytes, liveIndexBytes);
            UNIT_ASSERT_EQUAL(scanBoth(b), beforeB);
            Cerr << "Retired fresh bytes with shared prefixes (" << fillerCount + 3 << " versions, 2 runs)"
                << " before conversion " << liveIndexBytes + retainedData
                << ", overlapping indexes " << overlapIndexBytes << ", packed " << packedBytes << Endl;
            a.Destroy();
            b.Destroy();
            UNIT_ASSERT_VALUES_EQUAL(env.IndexBytes->Val(), indexBaseline);
        }

        Y_UNIT_TEST(ExactLookupStopsAtInvisibleTail) {
            using TData = TFreshIndexAndData<TKeyLogoBlob, TMemRecLogoBlob>;
            using TSnap = TFreshIndexAndDataSnapshot<TKeyLogoBlob, TMemRecLogoBlob>;
            auto key = [](ui32 step) { return TKeyLogoBlob(TLogoBlobID(10, 1, step, 0, 1, 0)); };
            for (bool btree : {false, true}) {
                TTestContexts ctx;
                const auto hull = ctx.GetHullCtx();
                hull->VCfg->UseFreshLogoBlobBTree = btree;
                auto data = MakeIntrusive<TData>(hull, Arena);
                data->Put(1, key(1), TMemRecLogoBlob());
                data->Put(2, key(1), TMemRecLogoBlob());
                TSnap snap(data, EFreshSnapshot::Data);
                for (ui32 i = 2; i < 2048; ++i) {
                    data->Put(i + 1, key(i), TMemRecLogoBlob());
                }

                TSnap::TForwardIterator raw(hull, &snap);
                for (size_t hit = 0; hit < 2; ++hit) {
                    TVersionMerger<TKeyLogoBlob, TMemRecLogoBlob> merger;
                    UNIT_ASSERT(raw.PutExactToMerger(key(1), &merger));
                    UNIT_ASSERT_VALUES_EQUAL(merger.Versions.size(), 2);
                    UNIT_ASSERT_VALUES_EQUAL(std::get<1>(merger.Versions[0]), 1);
                    UNIT_ASSERT_VALUES_EQUAL(std::get<1>(merger.Versions[1]), 2);
                    UNIT_ASSERT(raw.Valid() && raw.GetCurKey() == key(2));
                    UNIT_ASSERT(!raw.PutExactToMerger(key(2), &merger));
                    UNIT_ASSERT_VALUES_EQUAL(merger.Versions.size(), 2);
                }
            }
        }

        Y_UNIT_TEST(LogoBlobVisibilityAndReclamation) {
            CheckLogoBlobVisibilityAndReclamation(false);
        }

        Y_UNIT_TEST(LogoBlobVisibilityAndReclamationBTree) {
            CheckLogoBlobVisibilityAndReclamation(true);
        }

        void CheckLogoBlobCursorsAcrossWrites(bool enableBTree) {
            using TSnapshot = TFreshDataSnapshot<TKeyLogoBlob, TMemRecLogoBlob>;
            using TVersion = TVersionMerger<TKeyLogoBlob, TMemRecLogoBlob>::TVersion;
            TLogoBlobFreshFixture env(enableBTree);
            const auto groupType = env.HullCtx->VCtx->Top->GType;
            const auto makeKey = [](ui32 stream, ui32 step, ui32 cookie = 0) {
                return TKeyLogoBlob(TLogoBlobID(100 + stream / 4, 1, step, stream % 4, 1, cookie));
            };
            const auto pivot = makeKey(3, 31);
            const auto gap = makeKey(3, 30);
            TIngress keep;
            keep.SetKeep(TIngress::IngressMode(groupType), CollectModeKeep);
            const TMemRecLogoBlob keepRec(keep);
            const TMemRecLogoBlob memRec;
            TVector<TVersion> records;
            ui64 lsn = 0;
            const auto put = [&](const TKeyLogoBlob& key, const TMemRecLogoBlob& rec) {
                env.Fresh.Put(++lsn, key, rec);
                records.emplace_back(key, lsn, Describe(rec));
            };
            const auto expected = [&](bool forward, const TKeyLogoBlob& seek, ui64 cutoff) {
                TVector<TVersion> result;
                for (const auto& record : records) {
                    const auto& key = std::get<0>(record);
                    if (std::get<1>(record) <= cutoff && (forward ? seek <= key : key <= seek)) {
                        result.push_back(record);
                    }
                }
                std::sort(result.begin(), result.end(), [forward](const TVersion& a, const TVersion& b) {
                    const auto& left = std::get<0>(a);
                    const auto& right = std::get<0>(b);
                    if (left == right) {
                        return std::get<1>(a) < std::get<1>(b);
                    }
                    return forward ? left < right : right < left;
                });
                return result;
            };

            constexpr ui32 streams = 8;
            for (ui32 step = 1; step <= 63; step += 2) {
                for (ui32 stream = 0; stream < streams; ++stream) {
                    put(makeKey(stream, step), memRec);
                }
            }
            put(makeKey(3, 31, 1), keepRec);
            // These versions span multiple leaves between neighboring blob IDs.
            for (ui32 i = 0; i < 64; ++i) {
                put(pivot, keepRec);
            }
            env.Fresh.Put(lsn, pivot, memRec);
            auto snap = env.Fresh.GetSnapshot(EFreshSnapshot::Index);
            const ui64 cutoff = lsn;
            std::optional<TSnapshot::TForwardIterator> forward(std::in_place, env.HullCtx, &snap);
            std::optional<TSnapshot::TBackwardIterator> backward(std::in_place, env.HullCtx, &snap);
            forward->Seek(gap);
            backward->Seek(pivot);
            UNIT_ASSERT_EQUAL(forward->GetCurKey(), pivot);
            UNIT_ASSERT_EQUAL(backward->GetCurKey(), pivot);
            auto forwardCopy = *forward;
            auto backwardCopy = *backward;

            put(gap, memRec);
            put(pivot, memRec);
            forward->Seek(makeKey(7, 63));
            backward->Prev();
            forward.reset();
            backward.reset();
            for (ui32 step = 65; step <= 511; step += 2) {
                for (ui32 stream = 0; stream < streams; ++stream) {
                    put(makeKey(stream, step), memRec);
                }
            }
            put(makeKey(0, 2), keepRec);

            auto forwardCached = forwardCopy;
            const auto forwardVersions = ScanFrom<TKeyLogoBlob, TMemRecLogoBlob>(forwardCopy);
            const auto backwardVersions = ScanFrom<TKeyLogoBlob, TMemRecLogoBlob>(backwardCopy);
            UNIT_ASSERT_EQUAL(forwardVersions, expected(true, gap, cutoff));
            UNIT_ASSERT_EQUAL(backwardVersions, expected(false, pivot, cutoff));
            forwardCached.Seek(pivot);
            const auto cachedVersions = ScanFrom<TKeyLogoBlob, TMemRecLogoBlob>(forwardCached);
            UNIT_ASSERT_EQUAL(cachedVersions, forwardVersions);
            UNIT_ASSERT_EQUAL(Scan<false>(env.HullCtx, snap, gap), expected(false, gap, cutoff));
            UNIT_ASSERT(Scan<false>(env.HullCtx, snap, TKeyLogoBlob::First()).empty());
            UNIT_ASSERT(Scan<true>(env.HullCtx, snap, TKeyLogoBlob::Inf()).empty());

            auto latest = env.Fresh.GetSnapshot(EFreshSnapshot::Index);
            UNIT_ASSERT_EQUAL(Scan<true>(env.HullCtx, latest, TKeyLogoBlob::First()),
                expected(true, TKeyLogoBlob::First(), lsn));
            UNIT_ASSERT_EQUAL(Scan<false>(env.HullCtx, latest, TKeyLogoBlob::Inf()),
                expected(false, TKeyLogoBlob::Inf(), lsn));
        }

        Y_UNIT_TEST(LogoBlobCursorsAcrossWrites) {
            CheckLogoBlobCursorsAcrossWrites(false);
            CheckLogoBlobCursorsAcrossWrites(true);
        }

        Y_UNIT_TEST(LogoBlobExactDuplicate) {
            using TIndex = TFreshIndex<TKeyLogoBlob, TMemRecLogoBlob>;
            TTestContexts contexts;
            const auto vctx = contexts.GetVCtx();
            const TKeyLogoBlob key(TLogoBlobID(1, 1, 1, 0, 1, 0));
            const TMemRecLogoBlob original;
            TIngress keep;
            keep.SetKeep(TIngress::IngressMode(vctx->Top->GType), CollectModeKeep);
            const TMemRecLogoBlob updated(keep);
            for (const bool enableBTree : {false, true}) {
                TIndex index(vctx, enableBTree);
                UNIT_ASSERT(index.Insert(TIndex::TIdxKey(1, key, original)));
                UNIT_ASSERT(!index.Insert(TIndex::TIdxKey(1, key, updated)));
                UNIT_ASSERT(index.Insert(TIndex::TIdxKey(2, key, updated)));
                TIndex::TIterator(&index).Visit([&](auto& cursor) {
                    cursor.Seek(key);
                    UNIT_ASSERT(cursor.Valid());
                    UNIT_ASSERT_VALUES_EQUAL(cursor.GetLsn(), 1);
                    UNIT_ASSERT_EQUAL(Describe(cursor.GetMemRec()), Describe(original));
                    cursor.Next();
                    UNIT_ASSERT(cursor.Valid());
                    UNIT_ASSERT_VALUES_EQUAL(cursor.GetLsn(), 2);
                    UNIT_ASSERT_EQUAL(Describe(cursor.GetMemRec()), Describe(updated));
                    cursor.Next();
                    UNIT_ASSERT(!cursor.Valid());
                });
            }
        }

        Y_UNIT_TEST(PackedBytesExcludePostCutoffTail) {
            auto packedBytes = [](bool enableBTree, ui32 tail) {
                TLogoBlobFreshFixture env(enableBTree);
                const i64 indexBaseline = env.IndexBytes->Val();

                for (ui32 i = 1; i <= 32; ++i) {
                    env.Fresh.Put(i, TKeyLogoBlob(TLogoBlobID(1, 1, i, 0, 1, 0)), TMemRecLogoBlob());
                }
                auto snap = env.Fresh.GetSnapshot(EFreshSnapshot::Index);
                if (tail) {
                    for (ui32 i = 1; i <= tail; ++i) {
                        env.Fresh.Put(i + 32, TKeyLogoBlob(TLogoBlobID(i + 1, 1, 1, 0, 1, 0)), TMemRecLogoBlob());
                    }
                    auto later = env.Fresh.GetSnapshot(EFreshSnapshot::Index);
                    later.Destroy();
                }

                UNIT_ASSERT_LT(env.RetireFresh(), 0);
                return env.IndexBytes->Val() - indexBaseline;
            };
            for (const bool enableBTree : {false, true}) {
                const i64 withoutTail = packedBytes(enableBTree, 0);
                UNIT_ASSERT_GT(withoutTail, 0);
                UNIT_ASSERT_VALUES_EQUAL(packedBytes(enableBTree, 2048), withoutTail);
            }
        }

        void CheckPackingBudgetCoversPinnedIndex(bool enableBTree) {
            using NFreshSegment::TIndexPackingReservation;
            TLogoBlobFreshFixture env(enableBTree);
            const TKeyLogoBlob key(TLogoBlobID(1, 1, 1, 0, 1, 0));
            const TMemRecLogoBlob memRec;

            env.Fresh.Put(1, key, memRec);
            auto first = env.Fresh.GetSnapshot(EFreshSnapshot::Index);
            using TIterator = TFreshDataSnapshot<TKeyLogoBlob, TMemRecLogoBlob>::TForwardIterator;
            std::optional<TIterator> pinned(std::in_place, env.HullCtx, &first);
            const auto beforePacking = TIndexPackingReservation::GetAvailableBytes();
            const i64 packedBytes = env.RetireFresh();
            const auto remaining = TIndexPackingReservation::GetAvailableBytes();
            UNIT_ASSERT_GT(packedBytes, 0);
            UNIT_ASSERT_VALUES_EQUAL(beforePacking - remaining, size_t(packedBytes));

            TIndexPackingReservation otherConversions(remaining);
            UNIT_ASSERT(otherConversions);
            env.Fresh.Put(2, key, memRec);
            auto fallback = env.Fresh.GetSnapshot(EFreshSnapshot::Index);
            UNIT_ASSERT_VALUES_EQUAL(env.RetireFresh(), 0);
            const auto versions = Scan<true>(env.HullCtx, fallback, key);
            UNIT_ASSERT_VALUES_EQUAL(versions.size(), 1);
            UNIT_ASSERT_EQUAL(versions.front(), std::tuple(key, ui64(2), Describe(memRec)));

            pinned.reset();
            env.Fresh.Put(3, key, memRec);
            auto next = env.Fresh.GetSnapshot(EFreshSnapshot::Index);
            env.Fresh.Put(4, key, memRec); // only one of the two versions needs packed space
            UNIT_ASSERT_LT(env.RetireFresh(), 0);
            UNIT_ASSERT_VALUES_EQUAL(Scan<true>(env.HullCtx, next, key).size(), 1);

            env.Fresh.Put(5, key, memRec);
            env.Fresh.Put(6, key, memRec);
            auto both = env.Fresh.GetSnapshot(EFreshSnapshot::Index);
            UNIT_ASSERT_VALUES_EQUAL(env.RetireFresh(), 0);
            UNIT_ASSERT_VALUES_EQUAL(Scan<true>(env.HullCtx, both, key).size(), 2);
        }

        Y_UNIT_TEST(PackingBudgetCoversPinnedIndex) {
            CheckPackingBudgetCoversPinnedIndex(false);
            CheckPackingBudgetCoversPinnedIndex(true);
        }

        Y_UNIT_TEST(PackingScanLimitIncludesPostCutoffNodes) {
            auto retire = [](bool enableBTree, size_t nodes) {
                TLogoBlobFreshFixture env(enableBTree);
                const TKeyLogoBlob key(TLogoBlobID(1, 1, 1, 0, 1, 0));
                const TMemRecLogoBlob memRec;
                env.Fresh.Put(1, key, memRec);
                auto snap = env.Fresh.GetSnapshot(EFreshSnapshot::Index);
                for (size_t lsn = 2; lsn <= nodes; ++lsn) {
                    env.Fresh.Put(lsn, key, memRec);
                }

                const i64 delta = env.RetireFresh();
                const auto visible = Scan<true>(env.HullCtx, snap, key);
                UNIT_ASSERT_VALUES_EQUAL(visible.size(), 1);
                UNIT_ASSERT_EQUAL(visible.front(), std::tuple(key, ui64(1), Describe(memRec)));
                return delta;
            };
            for (const bool enableBTree : {false, true}) {
                UNIT_ASSERT_LT(retire(enableBTree, NFreshSegment::MaxIndexPackingNodes), 0);
                UNIT_ASSERT_VALUES_EQUAL(retire(enableBTree, NFreshSegment::MaxIndexPackingNodes + 1), 0);
            }
        }

        void CheckPinnedLookupDoesNotPackRetiredIndex(bool enableBTree) {
            TLogoBlobFreshFixture env(enableBTree);
            const i64 indexBaseline = env.IndexBytes->Val();

            const TKeyLogoBlob firstKey(TLogoBlobID(1, 1, 1, 0, 1, 0));
            const TKeyLogoBlob lateKey(TLogoBlobID(1, 1, 2, 0, 1, 0));
            const TKeyLogoBlob laterKey(TLogoBlobID(1, 1, 3, 0, 1, 0));
            const TKeyLogoBlob appendixKey(TLogoBlobID(1, 1, 4, 0, 1, 0));
            const TMemRecLogoBlob memRec;
            auto appendix = std::make_shared<TFreshAppendix<TKeyLogoBlob, TMemRecLogoBlob>>(env.HullCtx->VCtx->FreshIndex);
            appendix->Add(appendixKey, memRec);
            env.Fresh.PutAppendix(std::move(appendix), 1, 1);
            appendix.reset();
            const i64 indexWithAppendix = env.IndexBytes->Val();

            env.Fresh.Put(2, firstKey, memRec);
            auto snap = env.Fresh.GetSnapshot(EFreshSnapshot::Index);
            env.Fresh.Put(3, firstKey, memRec);
            env.Fresh.Put(4, laterKey, memRec);
            {
                TFreshDataSnapshot<TKeyLogoBlob, TMemRecLogoBlob>::TForwardIterator lookup(env.HullCtx, &snap);
                lookup.Seek(TKeyLogoBlob::First());
                snap.ReleaseIndexRegistrations();
                env.Fresh.Put(5, lateKey, memRec);

                UNIT_ASSERT_VALUES_EQUAL(env.RetireFresh(), 0);

                TVersionMerger<TKeyLogoBlob, TMemRecLogoBlob> merger;
                for (lookup.Seek(firstKey); lookup.Valid();) {
                    lookup.PutToMergerAndAdvance(&merger);
                }
                UNIT_ASSERT_VALUES_EQUAL(merger.Versions.size(), 2);
                UNIT_ASSERT_EQUAL(merger.Versions[0], std::tuple(firstKey, ui64(2), Describe(memRec)));
                UNIT_ASSERT_EQUAL(merger.Versions[1], std::tuple(appendixKey, ui64(0), Describe(memRec)));
            }
            UNIT_ASSERT_VALUES_EQUAL(env.IndexBytes->Val(), indexWithAppendix);
            snap.Destroy();
            UNIT_ASSERT_VALUES_EQUAL(env.IndexBytes->Val(), indexBaseline);
        }

        Y_UNIT_TEST(PinnedLookupDoesNotPackRetiredIndex) {
            CheckPinnedLookupDoesNotPackRetiredIndex(false);
            CheckPinnedLookupDoesNotPackRetiredIndex(true);
        }

        void CheckAppendixOnlySnapshotDoesNotPinIndex(bool enableBTree) {
            TLogoBlobFreshFixture env(enableBTree);
            const i64 indexBaseline = env.IndexBytes->Val();
            const TKeyLogoBlob appendixKey(TLogoBlobID(1, 1, 1, 0, 1, 0));
            const TKeyLogoBlob mutableIndexKey(TLogoBlobID(1, 1, 2, 0, 1, 0));
            auto appendix = std::make_shared<TFreshAppendix<TKeyLogoBlob, TMemRecLogoBlob>>(env.HullCtx->VCtx->FreshIndex);
            appendix->Add(appendixKey, TMemRecLogoBlob());
            env.Fresh.PutAppendix(std::move(appendix), 1, 1);
            appendix.reset();
            const i64 indexWithAppendix = env.IndexBytes->Val();
            auto snap = env.Fresh.GetSnapshot(EFreshSnapshot::Index);

            env.Fresh.Put(2, mutableIndexKey, TMemRecLogoBlob());
            {
                TFreshDataSnapshot<TKeyLogoBlob, TMemRecLogoBlob>::TForwardIterator pinned(env.HullCtx, &snap);
                pinned.Seek(appendixKey);
                env.RetireFresh();

                UNIT_ASSERT_VALUES_EQUAL(env.IndexBytes->Val(), indexWithAppendix);
                UNIT_ASSERT(pinned.Valid());
                UNIT_ASSERT_EQUAL(pinned.GetCurKey(), appendixKey);
                pinned.Next();
                UNIT_ASSERT(!pinned.Valid());
            }
            const auto reverse = Scan<false>(env.HullCtx, snap, mutableIndexKey);
            UNIT_ASSERT_VALUES_EQUAL(reverse.size(), 1);
            UNIT_ASSERT_EQUAL(std::get<0>(reverse.front()), appendixKey);
            snap.Destroy();
            UNIT_ASSERT_VALUES_EQUAL(env.IndexBytes->Val(), indexBaseline);
        }

        Y_UNIT_TEST(AppendixOnlySnapshotDoesNotPinIndex) {
            CheckAppendixOnlySnapshotDoesNotPinIndex(false);
            CheckAppendixOnlySnapshotDoesNotPinIndex(true);
        }

        template <class TKey, class TMemRec>
        void CheckFlatIndex(const TKey& key, const TMemRec& first, const TMemRec& second) {
            TTestContexts ctx;
            const auto hullCtx = ctx.GetHullCtx();
            const auto indexBytes = hullCtx->VCtx->FreshIndex.GetCounter();
            const auto& defaults = ctx.GetLevelIndexSettings();
            const TLevelIndexSettings settings(hullCtx, defaults.GetMaxSstsAtLevel0AtOnce(), defaults.BufSize,
                defaults.CompThreshold, defaults.FreshHistoryWindow, defaults.FreshHistoryBuckets, true, false);
            TFreshData<TKey, TMemRec> fresh(settings, CreateDefaultTimeProvider(), Arena);
            fresh.Put(1, key, first);
            fresh.Put(2, key, second);
            fresh.RequestSizeRotation();
            auto dreg = fresh.GetSnapshot(EFreshSnapshot::Index);

            UNIT_ASSERT(fresh.NeedsCompaction(2, false));
            auto old = fresh.FindSegmentForCompaction();
            auto duringCompaction = fresh.GetSnapshot(EFreshSnapshot::Index);
            const auto* oldSegment = old.Get();
            old.Drop();
            fresh.CompactionAborted();
            auto afterAbort = fresh.GetSnapshot();
            const auto versions = Scan<true>(hullCtx, afterAbort, key);
            afterAbort.Destroy();
            UNIT_ASSERT_VALUES_EQUAL(versions.size(), 2);
            UNIT_ASSERT_EQUAL(versions[0], std::tuple(key, ui64(1), Describe(first)));
            UNIT_ASSERT_EQUAL(versions[1], std::tuple(key, ui64(2), Describe(second)));
            UNIT_ASSERT_VALUES_EQUAL(fresh.GetFirstLsnToKeep(), 1);

            UNIT_ASSERT(fresh.NeedsCompaction(0, false));
            old = fresh.FindSegmentForCompaction();
            UNIT_ASSERT_EQUAL(old.Get(), oldSegment);
            const i64 beforeRetirement = indexBytes->Val();
            fresh.CompactionSstCreated(std::move(old));
            fresh.CompactionFinished();
            UNIT_ASSERT_VALUES_EQUAL(fresh.GetFirstLsnToKeep(), Max<ui64>());
            UNIT_ASSERT(indexBytes->Val() < beforeRetirement);
            UNIT_ASSERT_EQUAL(Scan<true>(hullCtx, dreg, key), versions);
            UNIT_ASSERT_EQUAL(Scan<false>(hullCtx, duringCompaction, key), versions);
        }

        Y_UNIT_TEST(RetiredBlocks) {
            CheckFlatIndex(TKeyBlock(7), TMemRecBlock(4), TMemRecBlock(5));
        }

        Y_UNIT_TEST(RetiredBarriers) {
            CheckFlatIndex(TKeyBarrier(8, 1, 2, 3, false),
                TMemRecBarrier(4, 5, TBarrierIngress(1)), TMemRecBarrier(4, 5, TBarrierIngress(2)));
        }
    }

} // NKikimr
