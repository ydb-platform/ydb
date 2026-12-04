#include "fresh_data.h"
#include "fresh_datasnap.h"
#include <ydb/core/blobstorage/vdisk/hulldb/base/hullds_ut.h>
#include <ydb/core/blobstorage/vdisk/hulldb/base/blobstorage_blob.h>
#include <ydb/core/blobstorage/vdisk/hulldb/base/hullbase_logoblob.h>
#include <library/cpp/testing/unittest/registar.h>

#include <util/stream/null.h>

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

        template <bool Forward, class TKey, class TMemRec>
        auto Scan(const THullCtxPtr& hullCtx, const TFreshDataSnapshot<TKey, TMemRec>& snap, const TKey& seek) {
            using TSnapshot = TFreshDataSnapshot<TKey, TMemRec>;
            using TIterator = std::conditional_t<Forward, typename TSnapshot::TForwardIterator,
                typename TSnapshot::TBackwardIterator>;
            TVersionMerger<TKey, TMemRec> merger;
            TIterator it(hullCtx, &snap);
            it.Seek(seek);
            while (it.Valid()) {
                it.PutToMerger(&merger);
                if constexpr (Forward) {
                    it.Next();
                } else {
                    it.Prev();
                }
            }
            return merger.Versions;
        }

        i64 RetireFresh(TFreshData<TKeyLogoBlob, TMemRecLogoBlob>& fresh,
                const NMonitoring::TDynamicCounters::TCounterPtr& indexBytes) {
            UNIT_ASSERT(fresh.NeedsCompaction(0, true));
            auto old = fresh.FindSegmentForCompaction();
            const i64 beforeRetirement = indexBytes->Val();
            fresh.CompactionSstCreated(std::move(old));
            fresh.CompactionFinished();
            return indexBytes->Val() - beforeRetirement;
        }

        struct TInlineReader {
            TBlobStorageGroupType GroupType;
            TString Bytes;

            static constexpr bool HaveToMergeData() { return true; }

            void AddFromFresh(const TMemRecLogoBlob& rec, const TRope* data, const TKeyLogoBlob& key, ui64 lsn) {
                UNIT_ASSERT(data);
                UNIT_ASSERT_VALUES_EQUAL(lsn, 1);
                const TDiskBlob blob(data, rec.GetLocalParts(GroupType), GroupType, key.LogoBlobID());
                TRope holder;
                Bytes = blob.GetPart(0, &holder).ConvertToString();
            }
        };

        Y_UNIT_TEST(LogoBlobVisibilityAndReclamation) {
            TTestContexts ctx;
            const auto hullCtx = ctx.GetHullCtx();
            const auto& groupType = hullCtx->VCtx->Top->GType;
            const auto indexBytes = hullCtx->VCtx->FreshIndex.GetCounter();
            const auto dataBytes = hullCtx->VCtx->FreshData.GetCounter();
            const i64 dataBaseline = dataBytes->Val();
            TFreshData<TKeyLogoBlob, TMemRecLogoBlob> fresh(ctx.GetLevelIndexSettings(),
                CreateDefaultTimeProvider(), Arena);
            const i64 indexBaseline = indexBytes->Val();

            const TLogoBlobID first(10, 1, 1, 0, 4096, 0);
            const TLogoBlobID later(10, 1, 2, 0, 4096, 0);
            const TKeyLogoBlob firstKey(first);
            const TKeyLogoBlob laterKey(later);
            const TKeyLogoBlob hugeKey(TLogoBlobID(20, 1, 1, 0, 1 << 20, 0));
            const TKeyLogoBlob prefixGap(TLogoBlobID(15, 1, 1, 0, 4096, 0));
            const auto localPart = NMatrix::TVectorType::MakeOneHot(0, groupType.TotalPartCount());
            const TIngress firstIngress = TIngress().ReplaceLocal(groupType, localPart);
            TIngress secondIngress = firstIngress;
            secondIngress.SetKeep(TIngress::IngressMode(groupType), CollectModeKeep);
            const ui32 partSize = groupType.PartSize(TLogoBlobID(first, 1));
            const TString original(partSize, 'a');
            fresh.PutLogoBlobWithData(1, firstKey, 1, firstIngress, TRope(original), std::nullopt);

            constexpr ui32 fillerCount = 192;
            for (ui32 i = 0; i < fillerCount; ++i) {
                fresh.Put(i + 2, TKeyLogoBlob(TLogoBlobID(10, 1, i + 4, 0, 1, 0)), TMemRecLogoBlob());
            }
            const TDiskPart hugeLocation(17, 128, groupType.PartSize(TLogoBlobID(hugeKey.LogoBlobID(), 1)));
            TMemRecLogoBlob hugeRec(firstIngress);
            hugeRec.SetHugeBlob(hugeLocation);
            fresh.Put(fillerCount + 2, hugeKey, hugeRec);
            auto a = fresh.GetSnapshot(EFreshSnapshot::Index);
            auto data = fresh.GetSnapshot();

            const ui64 secondLsn = fillerCount + 3;
            fresh.PutLogoBlobWithData(secondLsn, firstKey, 1, secondIngress, TRope(TString(partSize, 'b')), std::nullopt);
            auto b = fresh.GetSnapshot(EFreshSnapshot::Index);
            auto bCopy = b;
            b.Destroy();
            b = std::move(bCopy);

            fresh.PutLogoBlobWithData(secondLsn + 1, laterKey, 1, firstIngress, TRope(TString(partSize, 'c')), std::nullopt);
            auto newer = fresh.GetSnapshot(EFreshSnapshot::Index);
            const auto newerRecords = Scan<true>(hullCtx, newer, laterKey);
            UNIT_ASSERT_VALUES_EQUAL(newerRecords.size(), fillerCount + 2);
            UNIT_ASSERT_EQUAL(std::get<0>(newerRecords.front()), laterKey);
            UNIT_ASSERT_VALUES_EQUAL(std::get<1>(newerRecords.front()), secondLsn + 1);
            newer.Destroy();

            const auto scanBoth = [&](const auto& snap) {
                return std::pair{Scan<true>(hullCtx, snap, firstKey), Scan<false>(hullCtx, snap, TKeyLogoBlob::Inf())};
            };
            const auto beforeA = scanBoth(a);
            const auto beforeB = scanBoth(b);
            TMemRecLogoBlob inlineRec(firstIngress);
            const ui32 storedSize = partSize + TDiskBlob::GetBlobHeaderSize(hullCtx->VCfg->BlobHeaderMode);
            inlineRec.SetMemBlob(0, storedSize);
            const auto firstVersion = std::tuple(firstKey, ui64(1), Describe(inlineRec));
            TMemRecLogoBlob secondRec(secondIngress);
            secondRec.SetMemBlob(0, storedSize);
            const auto secondVersion = std::tuple(firstKey, secondLsn, Describe(secondRec));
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

            UNIT_ASSERT(fresh.NeedsCompaction(0, true));
            auto old = fresh.FindSegmentForCompaction();
            fresh.CompactionSstCreated(std::move(old));
            UNIT_ASSERT_VALUES_EQUAL(fresh.GetFirstLsnToKeep(), 1);
            fresh.CompactionFinished();
            UNIT_ASSERT_VALUES_EQUAL(fresh.GetFirstLsnToKeep(), Max<ui64>());
            UNIT_ASSERT(!fresh.CompactionInProgress());

            const i64 retainedData = dataBytes->Val() - dataBaseline;
            const i64 skipListBytes = indexBytes->Val() - indexBaseline;
            UNIT_ASSERT_VALUES_EQUAL(retainedData, partSize * 3);
            {
                TFreshDataSnapshot<TKeyLogoBlob, TMemRecLogoBlob>::TForwardIterator reader(hullCtx, &data);
                reader.Seek(firstKey);
                TInlineReader payload{groupType, {}};
                reader.PutToMerger(&payload);
                UNIT_ASSERT_VALUES_EQUAL(payload.Bytes, original);
            }

            i64 overlapIndexBytes;
            {
                TFreshDataSnapshot<TKeyLogoBlob, TMemRecLogoBlob>::TForwardIterator pinned(hullCtx, &a);
                pinned.Seek(TKeyLogoBlob::First());
                auto pinnedCopy = pinned;
                data.Destroy();
                overlapIndexBytes = indexBytes->Val() - indexBaseline;
                UNIT_ASSERT_VALUES_EQUAL(dataBytes->Val(), dataBaseline);
                const auto packedA = scanBoth(a);
                UNIT_ASSERT_EQUAL(packedA, beforeA);
                UNIT_ASSERT_EQUAL(scanBoth(b), beforeB);

                // Reuse a cached skiplist position for an inline record after the ropes are gone.
                pinnedCopy.Seek(firstKey);
                TVersionMerger<TKeyLogoBlob, TMemRecLogoBlob> cached;
                pinnedCopy.PutToMerger(&cached);
                UNIT_ASSERT_VALUES_EQUAL(cached.Versions.size(), 1);
                UNIT_ASSERT_EQUAL(cached.Versions.front(), packedA.first.front());
                const auto packed = Scan<true>(hullCtx, a, prefixGap);
                UNIT_ASSERT_VALUES_EQUAL(packed.size(), 1);
                UNIT_ASSERT_EQUAL(packed.front(), hugeVersion);
                const auto backward = Scan<false>(hullCtx, a, laterKey);
                UNIT_ASSERT_VALUES_EQUAL(backward.size(), 1);
                UNIT_ASSERT_EQUAL(backward.front(), firstVersion);
            }

            const i64 packedBytes = indexBytes->Val() - indexBaseline;
            UNIT_ASSERT_VALUES_EQUAL(overlapIndexBytes, skipListBytes + packedBytes);
            UNIT_ASSERT(packedBytes < skipListBytes);
            UNIT_ASSERT_EQUAL(scanBoth(b), beforeB);
            Cerr << "Retired fresh bytes with shared prefixes (" << fillerCount + 3 << " versions, 2 runs)"
                << " before conversion " << skipListBytes + retainedData
                << ", overlapping indexes " << overlapIndexBytes << ", packed " << packedBytes << Endl;
            a.Destroy();
            b.Destroy();
            UNIT_ASSERT_VALUES_EQUAL(indexBytes->Val(), indexBaseline);
        }

        Y_UNIT_TEST(PackedBytesExcludePostCutoffTail) {
            auto packedBytes = [](ui32 tail) {
                TTestContexts ctx;
                const auto hullCtx = ctx.GetHullCtx();
                const auto indexBytes = hullCtx->VCtx->FreshIndex.GetCounter();
                TFreshData<TKeyLogoBlob, TMemRecLogoBlob> fresh(ctx.GetLevelIndexSettings(),
                    CreateDefaultTimeProvider(), Arena);
                const i64 indexBaseline = indexBytes->Val();

                for (ui32 i = 1; i <= 32; ++i) {
                    fresh.Put(i, TKeyLogoBlob(TLogoBlobID(1, 1, i, 0, 1, 0)), TMemRecLogoBlob());
                }
                auto snap = fresh.GetSnapshot(EFreshSnapshot::Index);
                if (tail) {
                    for (ui32 i = 1; i <= tail; ++i) {
                        fresh.Put(i + 32, TKeyLogoBlob(TLogoBlobID(i + 1, 1, 1, 0, 1, 0)), TMemRecLogoBlob());
                    }
                    auto later = fresh.GetSnapshot(EFreshSnapshot::Index);
                    later.Destroy();
                }

                UNIT_ASSERT_LT(RetireFresh(fresh, indexBytes), 0);
                return indexBytes->Val() - indexBaseline;
            };
            const i64 withoutTail = packedBytes(0);
            UNIT_ASSERT_GT(withoutTail, 0);
            UNIT_ASSERT_VALUES_EQUAL(packedBytes(2048), withoutTail);
        }

        Y_UNIT_TEST(PackingBudgetCoversPinnedSkipList) {
            using NFreshSegment::TIndexPackingReservation;
            constexpr size_t versionBytes = TFreshPackedIndex<TKeyLogoBlob, TMemRecLogoBlob>::RecordBytes
                + sizeof(NLogoBlobIndex::TRecHigh);
            const auto available = TIndexPackingReservation::GetAvailableBytes();
            UNIT_ASSERT_GT(available, versionBytes);
            TIndexPackingReservation otherConversions(available - versionBytes);
            UNIT_ASSERT(otherConversions);

            TTestContexts ctx;
            const auto hullCtx = ctx.GetHullCtx();
            const auto indexBytes = hullCtx->VCtx->FreshIndex.GetCounter();
            TFreshData<TKeyLogoBlob, TMemRecLogoBlob> fresh(ctx.GetLevelIndexSettings(),
                CreateDefaultTimeProvider(), Arena);
            const TKeyLogoBlob key(TLogoBlobID(1, 1, 1, 0, 1, 0));
            const TMemRecLogoBlob memRec;

            fresh.Put(1, key, memRec);
            auto first = fresh.GetSnapshot(EFreshSnapshot::Index);
            using TIterator = TFreshDataSnapshot<TKeyLogoBlob, TMemRecLogoBlob>::TForwardIterator;
            std::optional<TIterator> pinned(std::in_place, hullCtx, &first);
            UNIT_ASSERT_GT(RetireFresh(fresh, indexBytes), 0);

            fresh.Put(2, key, memRec);
            auto fallback = fresh.GetSnapshot(EFreshSnapshot::Index);
            UNIT_ASSERT_VALUES_EQUAL(RetireFresh(fresh, indexBytes), 0);
            const auto versions = Scan<true>(hullCtx, fallback, key);
            UNIT_ASSERT_VALUES_EQUAL(versions.size(), 1);
            UNIT_ASSERT_EQUAL(versions.front(), std::tuple(key, ui64(2), Describe(memRec)));

            pinned.reset();
            fresh.Put(3, key, memRec);
            auto next = fresh.GetSnapshot(EFreshSnapshot::Index);
            fresh.Put(4, key, memRec); // only one of the two versions needs packed space
            UNIT_ASSERT_LT(RetireFresh(fresh, indexBytes), 0);
            UNIT_ASSERT_VALUES_EQUAL(Scan<true>(hullCtx, next, key).size(), 1);

            fresh.Put(5, key, memRec);
            fresh.Put(6, key, memRec);
            auto both = fresh.GetSnapshot(EFreshSnapshot::Index);
            UNIT_ASSERT_VALUES_EQUAL(RetireFresh(fresh, indexBytes), 0);
            UNIT_ASSERT_VALUES_EQUAL(Scan<true>(hullCtx, both, key).size(), 2);
        }

        Y_UNIT_TEST(PackingScanLimitIncludesPostCutoffNodes) {
            TTestContexts ctx;
            const auto hullCtx = ctx.GetHullCtx();
            const auto indexBytes = hullCtx->VCtx->FreshIndex.GetCounter();
            auto retire = [&](size_t nodes) {
                TFreshData<TKeyLogoBlob, TMemRecLogoBlob> fresh(ctx.GetLevelIndexSettings(),
                    CreateDefaultTimeProvider(), Arena);
                const TKeyLogoBlob key(TLogoBlobID(1, 1, 1, 0, 1, 0));
                const TMemRecLogoBlob memRec;
                fresh.Put(1, key, memRec);
                auto snap = fresh.GetSnapshot(EFreshSnapshot::Index);
                for (size_t lsn = 2; lsn <= nodes; ++lsn) {
                    fresh.Put(lsn, key, memRec);
                }

                const i64 delta = RetireFresh(fresh, indexBytes);
                const auto visible = Scan<true>(hullCtx, snap, key);
                UNIT_ASSERT_VALUES_EQUAL(visible.size(), 1);
                UNIT_ASSERT_EQUAL(visible.front(), std::tuple(key, ui64(1), Describe(memRec)));
                return delta;
            };
            UNIT_ASSERT_LT(retire(NFreshSegment::MaxIndexPackingNodes), 0);
            UNIT_ASSERT_VALUES_EQUAL(retire(NFreshSegment::MaxIndexPackingNodes + 1), 0);
        }

        Y_UNIT_TEST(PinnedLookupDoesNotPackRetiredIndex) {
            TTestContexts ctx;
            const auto hullCtx = ctx.GetHullCtx();
            const auto indexBytes = hullCtx->VCtx->FreshIndex.GetCounter();
            TFreshData<TKeyLogoBlob, TMemRecLogoBlob> fresh(ctx.GetLevelIndexSettings(),
                CreateDefaultTimeProvider(), Arena);
            const i64 indexBaseline = indexBytes->Val();

            const TKeyLogoBlob firstKey(TLogoBlobID(1, 1, 1, 0, 1, 0));
            const TKeyLogoBlob laterKey(TLogoBlobID(1, 1, 2, 0, 1, 0));
            const TKeyLogoBlob appendixKey(TLogoBlobID(1, 1, 3, 0, 1, 0));
            const TMemRecLogoBlob memRec;
            auto appendix = std::make_shared<TFreshAppendix<TKeyLogoBlob, TMemRecLogoBlob>>(hullCtx->VCtx->FreshIndex);
            appendix->Add(appendixKey, memRec);
            fresh.PutAppendix(std::move(appendix), 1, 1);
            appendix.reset();
            const i64 indexWithAppendix = indexBytes->Val();

            fresh.Put(2, firstKey, memRec);
            auto snap = fresh.GetSnapshot(EFreshSnapshot::Index);
            fresh.Put(3, firstKey, memRec);
            fresh.Put(4, laterKey, memRec);
            {
                TFreshDataSnapshot<TKeyLogoBlob, TMemRecLogoBlob>::TForwardIterator lookup(hullCtx, &snap);
                lookup.Seek(TKeyLogoBlob::First());
                snap.ReleaseIndexRegistrations();

                UNIT_ASSERT_VALUES_EQUAL(RetireFresh(fresh, indexBytes), 0);

                TVersionMerger<TKeyLogoBlob, TMemRecLogoBlob> merger;
                for (lookup.Seek(firstKey); lookup.Valid(); lookup.Next()) {
                    lookup.PutToMerger(&merger);
                }
                UNIT_ASSERT_VALUES_EQUAL(merger.Versions.size(), 2);
                UNIT_ASSERT_EQUAL(merger.Versions[0], std::tuple(firstKey, ui64(2), Describe(memRec)));
                UNIT_ASSERT_EQUAL(merger.Versions[1], std::tuple(appendixKey, ui64(0), Describe(memRec)));
            }
            UNIT_ASSERT_VALUES_EQUAL(indexBytes->Val(), indexWithAppendix);
            snap.Destroy();
            UNIT_ASSERT_VALUES_EQUAL(indexBytes->Val(), indexBaseline);
        }

        Y_UNIT_TEST(AppendixOnlySnapshotDoesNotPinSkipList) {
            TTestContexts ctx;
            const auto hullCtx = ctx.GetHullCtx();
            const auto indexBytes = hullCtx->VCtx->FreshIndex.GetCounter();
            TFreshData<TKeyLogoBlob, TMemRecLogoBlob> fresh(ctx.GetLevelIndexSettings(),
                CreateDefaultTimeProvider(), Arena);
            const i64 indexBaseline = indexBytes->Val();
            const TKeyLogoBlob appendixKey(TLogoBlobID(1, 1, 1, 0, 1, 0));
            const TKeyLogoBlob skipListKey(TLogoBlobID(1, 1, 2, 0, 1, 0));
            auto appendix = std::make_shared<TFreshAppendix<TKeyLogoBlob, TMemRecLogoBlob>>(hullCtx->VCtx->FreshIndex);
            appendix->Add(appendixKey, TMemRecLogoBlob());
            fresh.PutAppendix(std::move(appendix), 1, 1);
            appendix.reset();
            const i64 indexWithAppendix = indexBytes->Val();
            auto snap = fresh.GetSnapshot(EFreshSnapshot::Index);

            fresh.Put(2, skipListKey, TMemRecLogoBlob());
            {
                TFreshDataSnapshot<TKeyLogoBlob, TMemRecLogoBlob>::TForwardIterator pinned(hullCtx, &snap);
                pinned.Seek(appendixKey);
                UNIT_ASSERT(fresh.NeedsCompaction(0, true));
                auto old = fresh.FindSegmentForCompaction();
                fresh.CompactionSstCreated(std::move(old));
                fresh.CompactionFinished();

                UNIT_ASSERT_VALUES_EQUAL(indexBytes->Val(), indexWithAppendix);
                UNIT_ASSERT(pinned.Valid());
                UNIT_ASSERT_EQUAL(pinned.GetCurKey(), appendixKey);
                pinned.Next();
                UNIT_ASSERT(!pinned.Valid());
            }
            const auto reverse = Scan<false>(hullCtx, snap, skipListKey);
            UNIT_ASSERT_VALUES_EQUAL(reverse.size(), 1);
            UNIT_ASSERT_EQUAL(std::get<0>(reverse.front()), appendixKey);
            snap.Destroy();
            UNIT_ASSERT_VALUES_EQUAL(indexBytes->Val(), indexBaseline);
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
