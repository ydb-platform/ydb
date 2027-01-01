#include "hulldb_compstrat_ratio_batch.h"
#include "hulldb_compstrat_ratio_test_iterators.h"
#include "hulldb_compstrat_ratio.h"
#include "hulldb_compstrat_test_context.h"

#include <ydb/core/blobstorage/vdisk/hulldb/base/hullds_ut.h>
#include <ydb/core/blobstorage/vdisk/hulldb/hull_ds_all.h>
#include <ydb/core/blobstorage/vdisk/hulldb/test/test_sst.h>
#include <ydb/library/testlib/helpers.h>
#include <library/cpp/time_provider/time_provider.h>
#include <util/string/builder.h>

#include <optional>

namespace NKikimr {

    Y_UNIT_TEST_SUITE(THullStorageRatio) {

        using TLogoSst = TLevelSegment<TKeyLogoBlob, TMemRecLogoBlob>;
        using TLogoSstPtr = TIntrusivePtr<TLogoSst>;
        using TStorageRatioStrategy = NHullComp::TStrategyStorageRatio<TKeyLogoBlob, TMemRecLogoBlob>;
        using TStorageRatioFullBatch = NHullComp::TStorageRatioFullBatch<TKeyLogoBlob, TMemRecLogoBlob>;
        using TCalcStat = NHullComp::NTesting::TCalcStat;
        using TCountingIteratorFactory = NHullComp::NTesting::TCountingIteratorFactory<TKeyLogoBlob, TMemRecLogoBlob>;
        using TSstRatio = NHullComp::TSstRatio;
        using TSstRatioPtr = NHullComp::TSstRatioPtr;

        struct TTestRecord {
            TKeyLogoBlob Key;
            TMemRecLogoBlob MemRec;
        };

        struct TRatioValues {
            ui64 IndexItemsTotal;
            ui64 IndexItemsKeep;
            ui64 IndexBytesTotal;
            ui64 IndexBytesKeep;
            ui64 InplacedDataTotal;
            ui64 InplacedDataKeep;
            ui64 HugeDataTotal;
            ui64 HugeDataKeep;
            std::optional<ui64> InlinableHugeDataKeep;

            explicit TRatioValues(const TSstRatio& ratio)
                : IndexItemsTotal(ratio.IndexItemsTotal)
                , IndexItemsKeep(ratio.IndexItemsKeep)
                , IndexBytesTotal(ratio.IndexBytesTotal)
                , IndexBytesKeep(ratio.IndexBytesKeep)
                , InplacedDataTotal(ratio.InplacedDataTotal)
                , InplacedDataKeep(ratio.InplacedDataKeep)
                , HugeDataTotal(ratio.HugeDataTotal)
                , HugeDataKeep(ratio.HugeDataKeep)
                , InlinableHugeDataKeep(ratio.InlinableHugeDataKeep)
            {}
        };

        class TStorageRatioTestDb {
        public:
            TTestContexts Context;
            std::shared_ptr<TRopeArena> Arena =
                std::make_shared<TRopeArena>(&TRopeArenaBackend::Allocate);
            TIntrusivePtr<THullDs> Ds = MakeIntrusive<THullDs>(Context.GetHullCtx());
            TVector<TLogoSstPtr> Ssts;

            explicit TStorageRatioTestDb(bool allowKeepFlags = true, bool useBTree = false)
                : Context(135249920, 2ul << 20ul, allowKeepFlags)
            {
                Context.GetHullCtx()->VCfg->UseFreshLogoBlobBTree = useBTree;
                const TLevelIndexSettings& settings = Context.GetLevelIndexSettings();
                Ds->LogoBlobs = MakeIntrusive<TLogoBlobsDs>(settings, Arena);
                Ds->Blocks = MakeIntrusive<TBlocksDs>(settings, Arena);
                Ds->Barriers = MakeIntrusive<TBarriersDs>(settings, Arena);
            }

            TLogoSstPtr AddSst(
                    ui32 level,
                    TVector<TTestRecord> records,
                    const TVector<TDiskPart>& outbound = {})
            {
                Sort(records.begin(), records.end(), [](const TTestRecord& x, const TTestRecord& y) {
                    return x.Key < y.Key;
                });

                TTrackableVector<TLogoSst::TRec> index(
                    TMemoryConsumer(Context.GetVCtx()->SstIndex));
                index.reserve(records.size());
                for (const TTestRecord& record : records) {
                    index.emplace_back(record.Key, record.MemRec);
                }

                auto sst = NTest::MakeTestSst<TKeyLogoBlob, TMemRecLogoBlob>(
                    Context.GetVCtx(), Ssts.size() + 1, std::move(index), outbound,
                    TInstant::Zero(), Ssts.size() + 1);
                ResetRatio(sst);
                NTest::PutTestSst(*Ds->LogoBlobs, level, sst, NTest::ETestSstLevels::Grow);

                Ssts.push_back(sst);
                return sst;
            }

            void Load() {
                Ds->LogoBlobs->LoadCompleted();
                Ds->Blocks->LoadCompleted();
                Ds->Barriers->LoadCompleted();
            }

            void AddFresh(const TKeyLogoBlob& key, ECollectMode mode, ui64 lsn) {
                TIngress ingress;
                ingress.SetKeep(
                    TIngress::IngressMode(Context.GetVCtx()->Top->GType),
                    mode);
                Ds->LogoBlobs->PutToFresh(lsn, key, TMemRecLogoBlob(ingress));
            }

            void AddBarrier(
                    ui64 tabletId,
                    ui8 channel,
                    ui32 collectGen,
                    ui32 collectStep,
                    bool hard)
            {
                TBarrierIngress ingress;
                for (ui32 i = 0; i < Context.GetHullCtx()->IngressCache->TotalVDisks; ++i) {
                    TBarrierIngress::Merge(ingress, TBarrierIngress(static_cast<ui8>(i)));
                }

                Ds->Barriers->PutToFresh(
                    1,
                    TKeyBarrier(tabletId, channel, 1, 1, hard),
                    TMemRecBarrier(collectGen, collectStep, ingress));
            }

            void AddSoftBarrier(ui64 tabletId, ui8 channel, ui32 collectGen, ui32 collectStep) {
                AddBarrier(tabletId, channel, collectGen, collectStep, false);
            }

            void ResetRatios() {
                for (const TLogoSstPtr& sst : Ssts) {
                    ResetRatio(sst);
                }
            }

        private:
            static void ResetRatio(const TLogoSstPtr& sst) {
                TSstRatioPtr ratio = MakeIntrusive<TSstRatio>(TInstant::Zero());
                ratio->IndexItemsTotal = sst->Elements();
                ratio->IndexItemsKeep = sst->Elements();
                sst->StorageRatio.Set(ratio, TInstant::Zero());
            }
        };

        class TSteppingTimeProvider : public ITimeProvider {
        public:
            TSteppingTimeProvider(TInstant now, TDuration step)
                : Current(now)
                , Step(step)
            {}

            TInstant Now() override {
                const TInstant result = Current;
                Current += Step;
                return result;
            }

        private:
            TInstant Current;
            const TDuration Step;
        };

        class TTimeProviderGuard {
        public:
            explicit TTimeProviderGuard(TIntrusivePtr<ITimeProvider> timeProvider)
                : Original(TAppData::TimeProvider)
            {
                TAppData::TimeProvider = std::move(timeProvider);
            }

            ~TTimeProviderGuard() {
                TAppData::TimeProvider = std::move(Original);
            }

        private:
            TIntrusivePtr<ITimeProvider> Original;
        };

        static TKeyLogoBlob MakeKey(ui32 step) {
            return TKeyLogoBlob(TLogoBlobID(1, 1, step, 0, 100, 0));
        }

        static TIngress MakeIngress(TBlobStorageGroupType gtype, ECollectMode mode) {
            TIngress ingress;
            ingress.SetKeep(TIngress::IngressMode(gtype), mode);
            return ingress;
        }

        static TMemRecLogoBlob MakeDiskBlob(
                TBlobStorageGroupType gtype,
                ui32 size,
                ECollectMode mode = CollectModeDefault)
        {
            TMemRecLogoBlob memRec(MakeIngress(gtype, mode));
            memRec.SetDiskBlob(TDiskPart(100, size, size));
            return memRec;
        }

        static TMemRecLogoBlob MakeHugeBlob(
                TBlobStorageGroupType gtype,
                ui32 size,
                ECollectMode mode = CollectModeDefault)
        {
            TMemRecLogoBlob memRec(MakeIngress(gtype, mode));
            memRec.SetHugeBlob(TDiskPart(200, size, size));
            return memRec;
        }

        static TMemRecLogoBlob MakeManyHugeBlobs(
                TBlobStorageGroupType gtype,
                ui32 totalSize,
                ui32 numParts,
                ECollectMode mode = CollectModeDefault,
                ui32 outboundIndex = 0)
        {
            TMemRecLogoBlob memRec(MakeIngress(gtype, mode));
            memRec.SetManyHugeBlobs(outboundIndex, numParts, totalSize);
            return memRec;
        }

        static void AddGeneratedSst(
                TStorageRatioTestDb& db,
                ui32 level,
                const TVector<ui32>& steps,
                ui32 salt)
        {
            const TBlobStorageGroupType gtype = db.Context.GetVCtx()->Top->GType;
            TVector<TTestRecord> records;
            TVector<TDiskPart> outbound;
            records.reserve(steps.size());

            for (size_t i = 0; i < steps.size(); ++i) {
                const ui32 step = steps[i];
                const auto mode = static_cast<ECollectMode>((step + salt + i) % 4);
                const ui32 size = 1 + (step * 13 + salt * 7 + i * 3) % 1000;

                TMemRecLogoBlob memRec;
                switch ((step + salt + i) % 4) {
                    case 0:
                        memRec = TMemRecLogoBlob(MakeIngress(gtype, mode));
                        break;
                    case 1:
                        memRec = MakeDiskBlob(gtype, size, mode);
                        break;
                    case 2:
                        memRec = MakeHugeBlob(gtype, size, mode);
                        break;
                    case 3: {
                        const ui32 numParts = 1 + (step + salt) % 3;
                        const ui32 outboundIndex = outbound.size();
                        ui32 totalSize = 0;
                        for (ui32 part = 0; part < numParts; ++part) {
                            const ui32 partSize = size + part;
                            totalSize += partSize;
                            outbound.emplace_back(
                                1000 + salt * 10 + part,
                                part * 100,
                                partSize);
                        }
                        memRec = MakeManyHugeBlobs(
                            gtype,
                            totalSize,
                            numParts,
                            mode,
                            outboundIndex);
                        break;
                    }
                }

                records.push_back({MakeKey(step), memRec});
            }

            db.AddSst(level, std::move(records), outbound);
        }

        class TDeterministicRandom {
        public:
            explicit TDeterministicRandom(ui64 seed)
                : State(seed)
            {}

            ui32 Next(ui32 limit) {
                Y_ABORT_UNLESS(limit);
                State = State * 6364136223846793005ULL + 1442695040888963407ULL;
                return static_cast<ui32>((State >> 32) % limit);
            }

        private:
            ui64 State;
        };

        static std::unique_ptr<TStorageRatioTestDb> MakeStorageRatioTestDb() {
            auto db = std::make_unique<TStorageRatioTestDb>();
            const TBlobStorageGroupType gtype = db->Context.GetVCtx()->Top->GType;

            db->AddSst(0, {
                {MakeKey(1), MakeDiskBlob(gtype, 11, CollectModeKeep)},
                {MakeKey(2), MakeHugeBlob(gtype, 22, CollectModeDoNotKeep)},
                {MakeKey(4), MakeManyHugeBlobs(gtype, 77, 2)},
            }, {
                TDiskPart(301, 0, 33),
                TDiskPart(302, 0, 44),
            });

            db->AddSst(0, {
                {MakeKey(1), MakeHugeBlob(gtype, 12, CollectModeDoNotKeep)},
                {MakeKey(3), MakeDiskBlob(gtype, 23)},
                {MakeKey(4), MakeDiskBlob(gtype, 34, CollectModeKeep)},
            });

            db->AddSst(1, {
                {MakeKey(1), MakeDiskBlob(gtype, 13)},
                {MakeKey(2), MakeDiskBlob(gtype, 24, CollectModeKeep)},
                {MakeKey(5), MakeHugeBlob(gtype, 35)},
            });

            db->Load();
            db->AddFresh(MakeKey(1), CollectModeKeep, 10);
            db->AddFresh(MakeKey(4), CollectModeDoNotKeep, 11);
            db->AddSoftBarrier(1, 0, 1, 3);
            return db;
        }

        static void RunStorageRatio(
                THullDsSnap& snap,
                bool enableOptimization,
                bool allowGarbageCollection = true,
                TCalcStat* calcStat = nullptr,
                bool forceFullBatchDue = true)
        {
            snap.HullCtx->VCfg->FeatureFlags.SetEnableHullCompStorageRatioOptimization(
                enableOptimization);
            if (enableOptimization && forceFullBatchDue) {
                snap.HullCtx->StorageRatioFullBatchNextCalculationTime =
                    TInstant::Zero();
            }
            TStorageRatioStrategy strategy(
                snap.HullCtx,
                snap.LogoBlobsSnap,
                snap.BarriersSnap.GetMemViewSnap(),
                allowGarbageCollection);
            NHullComp::NTesting::RunInActorContext([&](auto&) {
                if (calcStat) {
                    *calcStat = {};
                    strategy.Work(TCountingIteratorFactory(*calcStat));
                } else {
                    strategy.Work();
                }
            });
        }

        static void SetDueSsts(
                TStorageRatioTestDb& db,
                const TVector<size_t>& dueIndices)
        {
            TVector<bool> due(db.Ssts.size(), false);
            for (size_t index : dueIndices) {
                UNIT_ASSERT(index < due.size());
                due[index] = true;
            }

            for (size_t i = 0; i < db.Ssts.size(); ++i) {
                const TInstant calculationTime = due[i]
                    ? TInstant::Zero()
                    : TInstant::Seconds(900);
                TSstRatioPtr ratio = MakeIntrusive<TSstRatio>(calculationTime);
                ratio->IndexItemsTotal = db.Ssts[i]->Elements();
                ratio->IndexItemsKeep = db.Ssts[i]->Elements();
                db.Ssts[i]->StorageRatio.Set(ratio, calculationTime);
            }
        }

        static THashMap<const TLogoSst*, TRatioValues> ReadRatios(
                const TVector<TLogoSstPtr>& ssts)
        {
            THashMap<const TLogoSst*, TRatioValues> result;
            for (const TLogoSstPtr& sst : ssts) {
                TSstRatioPtr ratio = sst->StorageRatio.Get();
                UNIT_ASSERT(ratio);
                result.emplace(sst.Get(), TRatioValues(*ratio));
            }
            return result;
        }

        static void AssertRatioEqual(
                const TRatioValues& expected,
                const TSstRatio& actual,
                const TString& context)
        {
            UNIT_ASSERT_VALUES_EQUAL_C(expected.IndexItemsTotal, actual.IndexItemsTotal, context);
            UNIT_ASSERT_VALUES_EQUAL_C(expected.IndexItemsKeep, actual.IndexItemsKeep, context);
            UNIT_ASSERT_VALUES_EQUAL_C(expected.IndexBytesTotal, actual.IndexBytesTotal, context);
            UNIT_ASSERT_VALUES_EQUAL_C(expected.IndexBytesKeep, actual.IndexBytesKeep, context);
            UNIT_ASSERT_VALUES_EQUAL_C(expected.InplacedDataTotal, actual.InplacedDataTotal, context);
            UNIT_ASSERT_VALUES_EQUAL_C(expected.InplacedDataKeep, actual.InplacedDataKeep, context);
            UNIT_ASSERT_VALUES_EQUAL_C(expected.HugeDataTotal, actual.HugeDataTotal, context);
            UNIT_ASSERT_VALUES_EQUAL_C(expected.HugeDataKeep, actual.HugeDataKeep, context);
            UNIT_ASSERT_C(expected.InlinableHugeDataKeep == actual.InlinableHugeDataKeep, context);
        }

        static void AssertRatiosEqual(
                const THashMap<const TLogoSst*, TRatioValues>& expected,
                const TVector<TLogoSstPtr>& ssts,
                const TString& context = {})
        {
            for (const TLogoSstPtr& sst : ssts) {
                TSstRatioPtr actual = sst->StorageRatio.Get();
                UNIT_ASSERT(actual);
                AssertRatioEqual(
                    expected.at(sst.Get()),
                    *actual,
                    TStringBuilder() << context << " sst# " << sst->FirstKey().ToString());
            }
        }

        static void AssertAlgorithmsEqual(
                TStorageRatioTestDb& db,
                bool allowGarbageCollection,
                const TString& context)
        {
            auto snap = db.Ds->GetIndexSnapshot();
            TTimeProviderGuard timeProvider(CreateDeterministicTimeProvider(1000));

            RunStorageRatio(
                snap,
                false,
                allowGarbageCollection);
            const auto expected = ReadRatios(db.Ssts);

            db.ResetRatios();
            RunStorageRatio(
                snap,
                true,
                allowGarbageCollection);
            AssertRatiosEqual(expected, db.Ssts, context);

            // Exercise the same calculators with test-only iterator adapters.
            // Scheduling and fallbacks still go through Work().
            for (bool enableOptimization : {false, true}) {
                db.ResetRatios();
                TCalcStat stat;
                RunStorageRatio(snap, enableOptimization, allowGarbageCollection, &stat);
                AssertRatiosEqual(expected, db.Ssts, TStringBuilder() << context << " counted");
                ui64 records = 0;
                for (const TLogoSstPtr& sst : db.Ssts) {
                    records += sst->Elements();
                }
                UNIT_ASSERT_VALUES_EQUAL_C(records, stat.SourceRecordsProcessed, context);
            }
        }


        Y_UNIT_TEST(StorageRatioFullBatchMatchesLegacy) {
            auto db = MakeStorageRatioTestDb();
            auto snap = db->Ds->GetIndexSnapshot();
            TTimeProviderGuard timeProvider(CreateDeterministicTimeProvider(1000));

            RunStorageRatio(snap, false);
            const auto expected = ReadRatios(db->Ssts);

            const TRatioValues& mixedDataRatio = expected.at(db->Ssts[0].Get());
            UNIT_ASSERT_VALUES_EQUAL(3, mixedDataRatio.IndexItemsTotal);
            UNIT_ASSERT_VALUES_EQUAL(11, mixedDataRatio.InplacedDataTotal);
            UNIT_ASSERT_VALUES_EQUAL(
                22 + 33 + 44 + 2 * sizeof(TDiskPart),
                mixedDataRatio.HugeDataTotal);

            db->ResetRatios();
            RunStorageRatio(snap, true);
            AssertRatiosEqual(expected, db->Ssts);

            TVector<TSstRatioPtr> currentRatios;
            currentRatios.reserve(db->Ssts.size());
            for (const TLogoSstPtr& sst : db->Ssts) {
                currentRatios.push_back(sst->StorageRatio.Get());
            }

            RunStorageRatio(snap, true, true, nullptr, false);
            for (size_t i = 0; i < db->Ssts.size(); ++i) {
                UNIT_ASSERT_VALUES_EQUAL(
                    currentRatios[i].Get(),
                    db->Ssts[i]->StorageRatio.Get().Get());
            }
        }

        Y_UNIT_TEST(StorageRatioFullBatchCountsOnlyNewInlineParts) {
            TStorageRatioTestDb db;
            const auto gtype = db.Context.GetVCtx()->Top->GType;
            auto withPart = [&](TMemRecLogoBlob record, ui8 part) {
                record.ReplaceLocalParts(gtype, NMatrix::TVectorType::MakeOneHot(part, gtype.TotalPartCount()));
                return record;
            };
            // Key 1 is duplicated inline, key 2 has different parts, and key 3 has no inline copy.
            db.AddSst(0, {
                {MakeKey(1), withPart(MakeHugeBlob(gtype, 11), 0)},
                {MakeKey(2), withPart(MakeHugeBlob(gtype, 22), 1)},
                {MakeKey(3), withPart(MakeHugeBlob(gtype, 33), 1)},
            });
            db.AddSst(1, {
                {MakeKey(1), withPart(MakeDiskBlob(gtype, 11), 0)},
                {MakeKey(2), withPart(MakeDiskBlob(gtype, 22), 0)},
            });
            db.Load();
            AssertAlgorithmsEqual(db, true, "shared huge and inline parts");
            for (const auto& sst : db.Ssts) {
                const auto ratio = sst->StorageRatio.Get();
                UNIT_ASSERT(ratio->InlinableHugeDataKeep);
                UNIT_ASSERT_VALUES_EQUAL(*ratio->InlinableHugeDataKeep, 22);
            }
        }

        Y_UNIT_TEST(StorageRatioInstrumentationPreservesLegacyTraversal) {
            TStorageRatioTestDb db;
            AddGeneratedSst(db, 0, {1, 20, 40}, 1);
            AddGeneratedSst(db, 0, {2, 3, 4, 5, 6, 7, 8, 9, 10, 20, 30}, 2);
            db.Load();
            db.AddFresh(MakeKey(20), CollectModeKeep, 100);
            db.AddFresh(MakeKey(25), CollectModeDefault, 101);
            db.AddFresh(MakeKey(100), CollectModeDoNotKeep, 102);
            auto snap = db.Ds->GetIndexSnapshot();
            const auto gtype = snap.HullCtx->VCtx->Top->GType;
            const auto ingressMode = TIngress::IngressMode(gtype);

            using TSubsIterator = TLogoSst::TMemIterator;
            using TDbIterator = TLogoBlobsSnapshot::TForwardIterator;
            using TMerger = TIndexRecordMerger<TKeyLogoBlob, TMemRecLogoBlob>;
            auto describe = [&](const TMerger& merger) -> TString {
                return TStringBuilder()
                    << merger.GetMemRec().GetIngress().GetCollectMode(ingressMode)
                    << ":" << merger.GetNumKeepFlags()
                    << ":" << merger.GetNumDoNotKeepFlags();
            };
            auto run = [&](bool instrumented, TCalcStat& stat) {
                TSubsIterator subsIt(db.Ssts[0].Get());
                subsIt.SeekToFirst();
                TDbIterator dbIt(snap.HullCtx, &snap.LogoBlobsSnap);
                TVector<TString> trace;
                auto doMerge = [&](const TKeyLogoBlob& key, const TMerger& subsMerger, const TMerger& dbMerger) {
                    trace.push_back(TStringBuilder()
                        << "merge:" << key.ToString()
                        << ":" << describe(subsMerger) << ":" << describe(dbMerger));
                };
                auto crash = [](const auto& source, const auto& database) {
                    return MergeIteratorWithWholeDbDefaultCrashReport(
                        "StorageRatio instrumentation test: ", source, database);
                };
                if (instrumented) {
                    using namespace NHullComp::NTesting;
                    TCountingIterator<TSubsIterator, EIteratorKind::Sst> source(subsIt, stat);
                    TCountingIterator<TDbIterator, EIteratorKind::Db> database(dbIt, stat);
                    MergeIteratorWithWholeDb<TMerger>(gtype, source, database, doMerge, crash);
                } else {
                    MergeIteratorWithWholeDb<TMerger>(gtype, subsIt, dbIt, doMerge, crash);
                }
                UNIT_ASSERT(!subsIt.Valid());
                UNIT_ASSERT(dbIt.Valid() && dbIt.GetCurKey() == MakeKey(100));
                return trace;
            };

            TCalcStat plainStat;
            const auto plain = run(false, plainStat);
            TCalcStat countedStat;
            const auto counted = run(true, countedStat);
            UNIT_ASSERT_VALUES_EQUAL(3, plain.size());
            UNIT_ASSERT_VALUES_EQUAL(plain.size(), counted.size());
            for (size_t i = 0; i < plain.size(); ++i) {
                UNIT_ASSERT_VALUES_EQUAL(plain[i], counted[i]);
            }
            // Merge 1, 20 and 40. Skip six keys before Seek(20), then skip 25 and 30.
            // Key 20 has two SST records and Fresh. Each merge also advances the heap.
            UNIT_ASSERT_VALUES_EQUAL(3, countedStat.KeysProcessed);
            UNIT_ASSERT_VALUES_EQUAL(3, countedStat.SourceRecordsProcessed);
            UNIT_ASSERT_VALUES_EQUAL(5, countedStat.DbRecordsMerged);
            UNIT_ASSERT_VALUES_EQUAL(2, countedStat.Seeks);
            UNIT_ASSERT_VALUES_EQUAL(11, countedStat.DbIteratorNexts);
        }

        Y_UNIT_TEST(StorageRatioFullBatchCalculatorWorksWithoutLegacy) {
            auto db = MakeStorageRatioTestDb();
            auto snap = db->Ds->GetIndexSnapshot();
            TTimeProviderGuard timeProvider(CreateDeterministicTimeProvider(1000));

            RunStorageRatio(snap, false);
            const auto expected = ReadRatios(db->Ssts);
            db->ResetRatios();

            // The calculator does not depend on the feature flag or due times.
            // Scheduling belongs to the caller, and overlapping SSTs must not
            // invoke the supplied per-SST fallback.
            const TInstant deadline = TInstant::Seconds(2000);
            snap.HullCtx->StorageRatioFullBatchNextCalculationTime = deadline;
            auto barriers = snap.BarriersSnap.CreateEssence(snap.HullCtx);
            TCalcStat calcStat;
            NHullComp::TStorageRatioStat stat;
            TStorageRatioFullBatch batch(
                snap.HullCtx, snap.LogoBlobsSnap, *barriers, true);
            batch.Calculate(
                TAppData::TimeProvider->Now(),
                stat,
                [](const TLogoSstPtr&) -> TSstRatioPtr {
                    UNIT_FAIL("Overlapping SSTs must use the batch calculator");
                    return {};
                },
                TCountingIteratorFactory(calcStat));

            AssertRatiosEqual(expected, db->Ssts, "standalone full batch");
            UNIT_ASSERT(stat.UsedBatchAlgorithm);
            UNIT_ASSERT(!stat.NonOverlappingFallback);
            UNIT_ASSERT_VALUES_EQUAL(db->Ssts.size(), stat.SstsChecked);
            UNIT_ASSERT_VALUES_EQUAL(9, calcStat.SourceRecordsProcessed);
            UNIT_ASSERT_VALUES_EQUAL(1, calcStat.Seeks);
            UNIT_ASSERT_VALUES_EQUAL(
                deadline, *snap.HullCtx->StorageRatioFullBatchNextCalculationTime);
        }

        Y_UNIT_TEST(StorageRatioFullBatchCalculatorDelegatesFallback) {
            TStorageRatioTestDb db;
            AddGeneratedSst(db, 0, {1, 2, 3}, 1);
            AddGeneratedSst(db, 0, {101, 102, 103}, 2);
            db.Load();
            auto snap = db.Ds->GetIndexSnapshot();
            TTimeProviderGuard timeProvider(CreateDeterministicTimeProvider(1000));

            RunStorageRatio(snap, false);
            THashMap<const TLogoSst*, TSstRatioPtr> expected;
            for (const TLogoSstPtr& sst : db.Ssts) {
                expected.emplace(sst.Get(), sst->StorageRatio.Get());
            }
            db.ResetRatios();

            auto barriers = snap.BarriersSnap.CreateEssence(snap.HullCtx);
            TCalcStat calcStat;
            NHullComp::TStorageRatioStat stat;
            THashMap<const TLogoSst*, ui32> calls;
            TStorageRatioFullBatch batch(
                snap.HullCtx, snap.LogoBlobsSnap, *barriers, true);
            batch.Calculate(
                TAppData::TimeProvider->Now(),
                stat,
                [&](const TLogoSstPtr& sst) {
                    ++calls[sst.Get()];
                    return expected.at(sst.Get());
                },
                TCountingIteratorFactory(calcStat));

            UNIT_ASSERT(stat.NonOverlappingFallback);
            UNIT_ASSERT(!stat.UsedBatchAlgorithm);
            UNIT_ASSERT_VALUES_EQUAL(db.Ssts.size(), stat.SstsChecked);
            UNIT_ASSERT_VALUES_EQUAL(db.Ssts.size(), calls.size());
            for (const TLogoSstPtr& sst : db.Ssts) {
                UNIT_ASSERT_VALUES_EQUAL(1, calls.at(sst.Get()));
                UNIT_ASSERT_VALUES_EQUAL(
                    expected.at(sst.Get()).Get(), sst->StorageRatio.Get().Get());
            }
            // The stub callback does no work; the batch scan must not run.
            UNIT_ASSERT_VALUES_EQUAL(0, calcStat.KeysProcessed);
            UNIT_ASSERT_VALUES_EQUAL(0, calcStat.SourceRecordsProcessed);
            UNIT_ASSERT_VALUES_EQUAL(0, calcStat.DbRecordsMerged);
            UNIT_ASSERT_VALUES_EQUAL(0, calcStat.Seeks);
            UNIT_ASSERT_VALUES_EQUAL(0, calcStat.DbIteratorNexts);
        }

        Y_UNIT_TEST(StorageRatioFullBatchReducesWork) {
            TStorageRatioTestDb db;
            TVector<ui32> steps;
            steps.reserve(100);
            for (ui32 step = 1; step <= 100; ++step) {
                steps.push_back(step);
            }

            for (ui32 sst = 0; sst < 8; ++sst) {
                AddGeneratedSst(db, 0, steps, sst * 10);
            }
            db.Load();
            for (ui32 step = 1; step <= 100; ++step) {
                db.AddFresh(
                    MakeKey(step),
                    static_cast<ECollectMode>(step % 4),
                    1000 + step);
            }

            auto snap = db.Ds->GetIndexSnapshot();
            TTimeProviderGuard timeProvider(CreateDeterministicTimeProvider(1000));

            TCalcStat perSstStat;
            RunStorageRatio(
                snap,
                false,
                true,
                &perSstStat);
            const auto expected = ReadRatios(db.Ssts);

            db.ResetRatios();
            TCalcStat batchStat;
            RunStorageRatio(
                snap,
                true,
                true,
                &batchStat);
            AssertRatiosEqual(expected, db.Ssts, "work statistics");

            UNIT_ASSERT_VALUES_EQUAL(800, perSstStat.KeysProcessed);
            UNIT_ASSERT_VALUES_EQUAL(100, batchStat.KeysProcessed);
            UNIT_ASSERT_VALUES_EQUAL(800, perSstStat.SourceRecordsProcessed);
            UNIT_ASSERT_VALUES_EQUAL(800, batchStat.SourceRecordsProcessed);
            UNIT_ASSERT_VALUES_EQUAL(7200, perSstStat.DbRecordsMerged);
            UNIT_ASSERT_VALUES_EQUAL(900, batchStat.DbRecordsMerged);
            UNIT_ASSERT_VALUES_EQUAL(8, perSstStat.Seeks);
            UNIT_ASSERT_VALUES_EQUAL(1, batchStat.Seeks);
            // Both scans also advance past the last SST key.
            UNIT_ASSERT_VALUES_EQUAL(800, perSstStat.DbIteratorNexts);
            UNIT_ASSERT_VALUES_EQUAL(100, batchStat.DbIteratorNexts);

            UNIT_ASSERT(batchStat.DbRecordsMerged < perSstStat.DbRecordsMerged);
            UNIT_ASSERT(batchStat.Seeks < perSstStat.Seeks);
            UNIT_ASSERT(batchStat.DbIteratorNexts < perSstStat.DbIteratorNexts);

            auto hullCtx = db.Context.GetHullCtx();
            auto& totals = hullCtx->StorageRatioGroup;
            UNIT_ASSERT_VALUES_EQUAL(2, totals.StorageRatioInvocations().Val());
            UNIT_ASSERT_VALUES_EQUAL(
                1,
                totals.StorageRatioFeatureDisabledCalculations().Val());
            UNIT_ASSERT_VALUES_EQUAL(
                0,
                totals.StorageRatioNoCalculationInvocations().Val());

            auto& perSst = hullCtx->StorageRatioPerSstGroup;
            UNIT_ASSERT_VALUES_EQUAL(1, perSst.StorageRatioCalculations().Val());
            UNIT_ASSERT_VALUES_EQUAL(8, perSst.StorageRatioSstsCalculated().Val());

            auto& batch = hullCtx->StorageRatioBatchGroup;
            UNIT_ASSERT_VALUES_EQUAL(1, batch.StorageRatioCalculations().Val());
            UNIT_ASSERT_VALUES_EQUAL(8, batch.StorageRatioSstsCalculated().Val());

            // Check the exported labels, not just the C++ counter members.
            auto counters = hullCtx->VCtx->VDiskCounters.Regular->FindSubgroup("subsystem", "storageratio");
            UNIT_ASSERT(counters);
            UNIT_ASSERT(!counters->FindSubgroup("algorithm", "legacy"));
            for (const TString& algorithm : {TString("per_sst"), TString("batch")}) {
                auto group = counters->FindSubgroup("algorithm", algorithm);
                UNIT_ASSERT_C(group, algorithm);
                auto calculations = group->FindCounter("StorageRatioCalculations");
                auto ssts = group->FindCounter("StorageRatioSstsCalculated");
                UNIT_ASSERT(calculations);
                UNIT_ASSERT(ssts);
                UNIT_ASSERT_VALUES_EQUAL(1, calculations->Val());
                UNIT_ASSERT_VALUES_EQUAL(8, ssts->Val());
                UNIT_ASSERT(group->FindCounter("StorageRatioElapsedMicroseconds"));
            }
        }

        Y_UNIT_TEST(StorageRatioFullBatchMergesFreshGapInSingleScan) {
            TStorageRatioTestDb db;

            TVector<ui32> spanningSteps;
            for (ui32 step = 1; step <= 10; ++step) {
                spanningSteps.push_back(step);
            }
            for (ui32 step = 701; step <= 710; ++step) {
                spanningSteps.push_back(step);
            }
            AddGeneratedSst(db, 0, spanningSteps, 1);

            TVector<ui32> overlappingSteps;
            for (ui32 offset = 0; offset < 10; ++offset) {
                overlappingSteps.push_back(701 + offset);
            }
            AddGeneratedSst(db, 0, overlappingSteps, 2);
            db.Load();
            for (ui32 offset = 0; offset < 10; ++offset) {
                db.AddFresh(
                    MakeKey(100 + offset),
                    CollectModeDefault,
                    100 + offset);
            }

            auto snap = db.Ds->GetIndexSnapshot();
            TTimeProviderGuard timeProvider(CreateDeterministicTimeProvider(1000));

            TCalcStat perSstStat;
            RunStorageRatio(snap, false, true, &perSstStat);
            const auto expected = ReadRatios(db.Ssts);

            db.ResetRatios();
            TCalcStat batchStat;
            RunStorageRatio(snap, true, true, &batchStat);
            AssertRatiosEqual(expected, db.Ssts, "large Fresh-only gap");

            // Fresh-only gap keys are visited once by the same heap; no
            // second iterator or additional Seek is needed to reach key 701.
            UNIT_ASSERT_VALUES_EQUAL(30, batchStat.KeysProcessed);
            UNIT_ASSERT_VALUES_EQUAL(30, batchStat.SourceRecordsProcessed);
            UNIT_ASSERT_VALUES_EQUAL(40, batchStat.DbRecordsMerged);
            UNIT_ASSERT_VALUES_EQUAL(1, batchStat.Seeks);
            UNIT_ASSERT_VALUES_EQUAL(30, batchStat.DbIteratorNexts);
            UNIT_ASSERT(batchStat.Seeks < perSstStat.Seeks);
            UNIT_ASSERT(batchStat.DbIteratorNexts < perSstStat.DbIteratorNexts);
        }

        Y_UNIT_TEST(StorageRatioFullBatchReducesSeeksWithoutDuplicateKeys) {
            for (bool allLevel0 : {false, true}) {
                TStorageRatioTestDb db;
                constexpr ui32 numSsts = 8;
                constexpr ui32 recordsPerSst = 100;
                for (ui32 i = 0; i < numSsts; ++i) {
                    TVector<ui32> steps;
                    for (ui32 j = 0; j < recordsPerSst; ++j) {
                        steps.push_back(1 + i + j * numSsts);
                    }
                    // Ranges overlap, but each key is present in just one SST.
                    AddGeneratedSst(db, allLevel0 ? 0 : i + 1, steps, i);
                }
                db.Load();
                db.AddSoftBarrier(1, 0, 1, 400);

                auto snap = db.Ds->GetIndexSnapshot();
                TTimeProviderGuard timeProvider(CreateDeterministicTimeProvider(1000));
                TCalcStat legacyStat;
                RunStorageRatio(snap, false, true, &legacyStat);
                const auto expected = ReadRatios(db.Ssts);

                db.ResetRatios();
                TCalcStat batchStat;
                RunStorageRatio(snap, true, true, &batchStat);
                AssertRatiosEqual(expected, db.Ssts, "interleaved unique keys");

                UNIT_ASSERT_VALUES_EQUAL(800, legacyStat.SourceRecordsProcessed);
                // The heap skips six intermediate keys without merging them before each gap Seek.
                UNIT_ASSERT_VALUES_EQUAL(800, legacyStat.DbRecordsMerged);
                UNIT_ASSERT_VALUES_EQUAL(800, legacyStat.Seeks);
                UNIT_ASSERT_VALUES_EQUAL(800 + numSsts * (recordsPerSst - 1) * 6, legacyStat.DbIteratorNexts);
                UNIT_ASSERT_VALUES_EQUAL(800, batchStat.KeysProcessed);
                UNIT_ASSERT_VALUES_EQUAL(800, batchStat.SourceRecordsProcessed);
                UNIT_ASSERT_VALUES_EQUAL(800, batchStat.DbRecordsMerged);
                UNIT_ASSERT_VALUES_EQUAL(1, batchStat.Seeks);
                UNIT_ASSERT_VALUES_EQUAL(800, batchStat.DbIteratorNexts);
                UNIT_ASSERT_VALUES_EQUAL(
                    1,
                    snap.HullCtx->StorageRatioBatchGroup.StorageRatioCalculations().Val());
            }
        }

        Y_UNIT_TEST_TWIN(StorageRatioFullBatchPreservesSourcesAcrossSstBoundaries, useBTree) {
            TStorageRatioTestDb db(true, useBTree);
            const auto gtype = db.Context.GetVCtx()->Top->GType;
            db.AddSst(1, {
                {MakeKey(10), MakeDiskBlob(gtype, 11)},
                {MakeKey(20), MakeManyHugeBlobs(gtype, 77, 2, CollectModeKeep)},
            }, {
                TDiskPart(301, 0, 33),
                TDiskPart(302, 0, 44),
            });
            db.AddSst(1, {
                {MakeKey(30), MakeManyHugeBlobs(gtype, 110, 2, CollectModeDoNotKeep)},
                {MakeKey(40), MakeHugeBlob(gtype, 55)},
            }, {
                // The same outbound offset in the next SST has different data.
                TDiskPart(401, 0, 50),
                TDiskPart(402, 0, 60),
            });
            db.AddSst(0, {
                {MakeKey(20), MakeDiskBlob(gtype, 13)},
                {MakeKey(30), MakeDiskBlob(gtype, 17)},
                {MakeKey(40), MakeDiskBlob(gtype, 19, CollectModeKeep)},
            });
            db.Load();
            db.AddSoftBarrier(1, 0, 1, 100);
            db.AddFresh(MakeKey(0), CollectModeKeep, 100);
            db.AddFresh(MakeKey(9), CollectModeKeep, 101);
            db.AddFresh(MakeKey(20), CollectModeDoNotKeep, 102);
            db.AddFresh(MakeKey(20), CollectModeKeep, 103);
            db.AddFresh(MakeKey(25), CollectModeKeep, 104);
            db.AddFresh(MakeKey(40), CollectModeDoNotKeep, 105);
            db.AddFresh(MakeKey(41), CollectModeKeep, 106);
            db.AddFresh(MakeKey(1000), CollectModeKeep, 107);

            auto snap = db.Ds->GetIndexSnapshot();
            // The heap must respect the Fresh snapshot's LSN.
            db.AddFresh(MakeKey(30), CollectModeKeep, 108);
            TTimeProviderGuard timeProvider(CreateDeterministicTimeProvider(1000));
            RunStorageRatio(snap, false);
            const auto expected = ReadRatios(db.Ssts);

            db.ResetRatios();
            TCalcStat stat;
            RunStorageRatio(snap, true, true, &stat);
            AssertRatiosEqual(expected, db.Ssts, "source lifetime and Fresh boundaries");
            UNIT_ASSERT_VALUES_EQUAL(11, db.Ssts[0]->StorageRatio.Get()->InplacedDataTotal);
            UNIT_ASSERT_VALUES_EQUAL(
                77 + 2 * sizeof(TDiskPart),
                db.Ssts[0]->StorageRatio.Get()->HugeDataTotal);
            UNIT_ASSERT_VALUES_EQUAL(
                110 + 2 * sizeof(TDiskPart) + 55,
                db.Ssts[1]->StorageRatio.Get()->HugeDataTotal);
            // Only the five DB keys 10, 20, 25, 30, 40 are merged. Fresh-only
            // prefix/tail keys and the post-snapshot record must be excluded.
            UNIT_ASSERT_VALUES_EQUAL(5, stat.KeysProcessed);
            UNIT_ASSERT_VALUES_EQUAL(7, stat.SourceRecordsProcessed);
            UNIT_ASSERT_VALUES_EQUAL(11, stat.DbRecordsMerged);
            UNIT_ASSERT_VALUES_EQUAL(1, stat.Seeks);
            UNIT_ASSERT_VALUES_EQUAL(5, stat.DbIteratorNexts);
        }

        Y_UNIT_TEST(StorageRatioDoesNoWorkBeforeNextScheduledCalculation) {
            auto db = MakeStorageRatioTestDb();
            auto snap = db->Ds->GetIndexSnapshot();
            TTimeProviderGuard timeProvider(CreateDeterministicTimeProvider(1000));

            auto checkAlgorithm = [&](bool enableOptimization) {
                SetDueSsts(*db, {});

                TVector<TSstRatioPtr> ratiosBeforeCalculation;
                ratiosBeforeCalculation.reserve(db->Ssts.size());
                for (const TLogoSstPtr& sst : db->Ssts) {
                    ratiosBeforeCalculation.push_back(sst->StorageRatio.Get());
                }

                if (enableOptimization) {
                    snap.HullCtx->StorageRatioFullBatchNextCalculationTime =
                        TInstant::Seconds(2000);
                }
                TCalcStat stat;
                RunStorageRatio(
                    snap,
                    enableOptimization,
                    true,
                    &stat,
                    false);

                for (size_t i = 0; i < db->Ssts.size(); ++i) {
                    UNIT_ASSERT_VALUES_EQUAL(
                        ratiosBeforeCalculation[i].Get(),
                        db->Ssts[i]->StorageRatio.Get().Get());
                }
                UNIT_ASSERT_VALUES_EQUAL(0, stat.KeysProcessed);
                UNIT_ASSERT_VALUES_EQUAL(0, stat.SourceRecordsProcessed);
                UNIT_ASSERT_VALUES_EQUAL(0, stat.DbRecordsMerged);
                UNIT_ASSERT_VALUES_EQUAL(0, stat.Seeks);
                UNIT_ASSERT_VALUES_EQUAL(0, stat.DbIteratorNexts);
            };

            checkAlgorithm(false);
            checkAlgorithm(true);

            auto hullCtx = db->Context.GetHullCtx();
            UNIT_ASSERT_VALUES_EQUAL(
                2,
                hullCtx->StorageRatioGroup.StorageRatioInvocations().Val());
            UNIT_ASSERT_VALUES_EQUAL(
                2,
                hullCtx->StorageRatioGroup
                    .StorageRatioNoCalculationInvocations()
                    .Val());
            UNIT_ASSERT_VALUES_EQUAL(
                0,
                hullCtx->StorageRatioPerSstGroup
                    .StorageRatioCalculations()
                    .Val());
            UNIT_ASSERT_VALUES_EQUAL(
                0,
                hullCtx->StorageRatioBatchGroup
                    .StorageRatioCalculations()
                    .Val());
        }

        Y_UNIT_TEST(StorageRatioFullBatchAllowsSstsSharedBySnapshots) {
            auto db = MakeStorageRatioTestDb();
            auto older = db->Ds->GetIndexSnapshot();
            db->AddFresh(MakeKey(2), CollectModeDoNotKeep, 100);
            auto newer = db->Ds->GetIndexSnapshot();
            TTimeProviderGuard timeProvider(CreateDeterministicTimeProvider(1000));

            ui64 totalRecords = 0;
            for (const TLogoSstPtr& sst : db->Ssts) {
                totalRecords += sst->Elements();
            }

            // The snapshots share SST objects, but see different Fresh states.
            // Revisit the older snapshot after publishing newer ratios to
            // ensure each calculation uses only its own snapshot's sources.
            TVector<ui64> mergedRecords;
            for (auto* snap : {&older, &newer, &older}) {
                db->ResetRatios();
                RunStorageRatio(*snap, false);
                const auto expected = ReadRatios(db->Ssts);

                db->ResetRatios();
                TCalcStat stat;
                RunStorageRatio(*snap, true, true, &stat);
                AssertRatiosEqual(expected, db->Ssts, "SSTs shared by snapshots");
                UNIT_ASSERT_VALUES_EQUAL(totalRecords, stat.SourceRecordsProcessed);
                UNIT_ASSERT_VALUES_EQUAL(1, stat.Seeks);
                mergedRecords.push_back(stat.DbRecordsMerged);
            }
            UNIT_ASSERT_VALUES_EQUAL(mergedRecords[0] + 1, mergedRecords[1]);
            UNIT_ASSERT_VALUES_EQUAL(mergedRecords[0], mergedRecords[2]);
        }

        Y_UNIT_TEST(StorageRatioFullBatchRecalculatesAllSstsAtVdiskDeadline) {
            auto db = MakeStorageRatioTestDb();
            auto snap = db->Ds->GetIndexSnapshot();
            TTimeProviderGuard timeProvider(CreateDeterministicTimeProvider(1000));

            RunStorageRatio(snap, false);
            const auto expected = ReadRatios(db->Ssts);

            SetDueSsts(*db, {0});
            TVector<TSstRatioPtr> ratiosBeforeCalculation;
            ratiosBeforeCalculation.reserve(db->Ssts.size());
            for (const TLogoSstPtr& sst : db->Ssts) {
                ratiosBeforeCalculation.push_back(sst->StorageRatio.Get());
            }

            TCalcStat fullBatchStat;
            RunStorageRatio(snap, true, true, &fullBatchStat);
            AssertRatiosEqual(expected, db->Ssts, "full batch");

            ui64 totalRecords = 0;
            TVector<TSstRatioPtr> calculatedRatios;
            calculatedRatios.reserve(db->Ssts.size());
            for (size_t i = 0; i < db->Ssts.size(); ++i) {
                UNIT_ASSERT_VALUES_UNEQUAL(
                    ratiosBeforeCalculation[i].Get(),
                    db->Ssts[i]->StorageRatio.Get().Get());
                totalRecords += db->Ssts[i]->Elements();
                calculatedRatios.push_back(db->Ssts[i]->StorageRatio.Get());
            }
            UNIT_ASSERT_VALUES_EQUAL(
                totalRecords,
                fullBatchStat.SourceRecordsProcessed);

            auto hullCtx = db->Context.GetHullCtx();
            const TDuration calcPeriod =
                hullCtx->HullCompStorageRatioCalcPeriod;
            UNIT_ASSERT(
                hullCtx->StorageRatioFullBatchNextCalculationTime.has_value());
            const TInstant nextCalculationTime =
                *hullCtx->StorageRatioFullBatchNextCalculationTime;
            UNIT_ASSERT(nextCalculationTime > TInstant::Seconds(1000));
            UNIT_ASSERT(nextCalculationTime <=
                TInstant::Seconds(1000) + calcPeriod);
            for (const TLogoSstPtr& sst : db->Ssts) {
                UNIT_ASSERT_VALUES_EQUAL(
                    TInstant::Seconds(1000),
                    sst->StorageRatio.GetCalculationTime());
            }

            TCalcStat noWorkStat;
            RunStorageRatio(snap, true, true, &noWorkStat, false);
            UNIT_ASSERT_VALUES_EQUAL(0, noWorkStat.SourceRecordsProcessed);
            for (size_t i = 0; i < db->Ssts.size(); ++i) {
                UNIT_ASSERT_VALUES_EQUAL(
                    calculatedRatios[i].Get(),
                    db->Ssts[i]->StorageRatio.Get().Get());
            }

            UNIT_ASSERT_VALUES_EQUAL(
                1,
                hullCtx->StorageRatioGroup
                    .StorageRatioFullRecalculations()
                    .Val());
            UNIT_ASSERT_VALUES_EQUAL(
                db->Ssts.size(),
                hullCtx->StorageRatioBatchGroup
                    .StorageRatioSstsCalculated()
                    .Val());
        }

        Y_UNIT_TEST(StorageRatioFullBatchIgnoresPerSstDueAtVdiskDeadline) {
            auto db = MakeStorageRatioTestDb();
            auto snap = db->Ds->GetIndexSnapshot();

            {
                TTimeProviderGuard timeProvider(
                    CreateDeterministicTimeProvider(1000));
                RunStorageRatio(snap, false);
            }
            const auto expected = ReadRatios(db->Ssts);

            TVector<TSstRatioPtr> ratiosBeforeCalculation;
            ratiosBeforeCalculation.reserve(db->Ssts.size());
            for (const TLogoSstPtr& sst : db->Ssts) {
                ratiosBeforeCalculation.push_back(sst->StorageRatio.Get());
            }

            auto hullCtx = db->Context.GetHullCtx();
            const TInstant deadline = TInstant::Seconds(1100);
            hullCtx->StorageRatioFullBatchNextCalculationTime = deadline;

            TCalcStat stat;
            {
                TTimeProviderGuard timeProvider(
                    MakeIntrusive<TSteppingTimeProvider>(
                        deadline,
                        TDuration::Zero()));
                RunStorageRatio(snap, true, true, &stat, false);
            }

            AssertRatiosEqual(expected, db->Ssts, "not-due full batch");
            ui64 totalRecords = 0;
            for (size_t i = 0; i < db->Ssts.size(); ++i) {
                UNIT_ASSERT_VALUES_UNEQUAL(
                    ratiosBeforeCalculation[i].Get(),
                    db->Ssts[i]->StorageRatio.Get().Get());
                UNIT_ASSERT_VALUES_EQUAL(
                    deadline,
                    db->Ssts[i]->StorageRatio.GetCalculationTime());
                totalRecords += db->Ssts[i]->Elements();
            }
            UNIT_ASSERT_VALUES_EQUAL(
                totalRecords,
                stat.SourceRecordsProcessed);
            UNIT_ASSERT_VALUES_EQUAL(
                1,
                hullCtx->StorageRatioGroup
                    .StorageRatioFullRecalculations()
                    .Val());
        }

        Y_UNIT_TEST(StorageRatioFullBatchIgnoresSstDueUntilVdiskDeadline) {
            auto db = MakeStorageRatioTestDb();
            auto snap = db->Ds->GetIndexSnapshot();

            {
                TTimeProviderGuard timeProvider(
                    CreateDeterministicTimeProvider(900));
                RunStorageRatio(snap, false);
            }
            const auto expected = ReadRatios(db->Ssts);

            // A newly created SST does not reset an established periodic cadence.
            TStorageRatioFullBatch::ScheduleNextCalculation(
                *snap.HullCtx, TInstant::Seconds(1000));
            SetDueSsts(*db, {0});
            TVector<TSstRatioPtr> ratiosBeforeCalculation;
            ratiosBeforeCalculation.reserve(db->Ssts.size());
            for (const TLogoSstPtr& sst : db->Ssts) {
                ratiosBeforeCalculation.push_back(sst->StorageRatio.Get());
            }

            TCalcStat initializationStat;
            {
                TTimeProviderGuard timeProvider(
                    MakeIntrusive<TSteppingTimeProvider>(
                        TInstant::Seconds(1000),
                        TDuration::Zero()));
                RunStorageRatio(
                    snap,
                    true,
                    true,
                    &initializationStat,
                    false);
            }
            UNIT_ASSERT_VALUES_EQUAL(
                0,
                initializationStat.SourceRecordsProcessed);

            auto hullCtx = db->Context.GetHullCtx();
            UNIT_ASSERT(
                hullCtx->StorageRatioFullBatchNextCalculationTime.has_value());
            const TInstant deadline =
                *hullCtx->StorageRatioFullBatchNextCalculationTime;
            UNIT_ASSERT(deadline > TInstant::Seconds(1000));
            UNIT_ASSERT(deadline <= TInstant::Seconds(1000) +
                hullCtx->HullCompStorageRatioCalcPeriod);

            TCalcStat beforeDeadlineStat;
            {
                TTimeProviderGuard timeProvider(
                    MakeIntrusive<TSteppingTimeProvider>(
                        deadline - TDuration::MicroSeconds(1),
                        TDuration::Zero()));
                RunStorageRatio(
                    snap,
                    true,
                    true,
                    &beforeDeadlineStat,
                    false);
            }
            UNIT_ASSERT_VALUES_EQUAL(
                0,
                beforeDeadlineStat.SourceRecordsProcessed);
            for (size_t i = 0; i < db->Ssts.size(); ++i) {
                UNIT_ASSERT_VALUES_EQUAL(
                    ratiosBeforeCalculation[i].Get(),
                    db->Ssts[i]->StorageRatio.Get().Get());
            }
            UNIT_ASSERT_VALUES_EQUAL(
                0,
                hullCtx->StorageRatioGroup
                    .StorageRatioFullRecalculations()
                    .Val());

            TCalcStat atDeadlineStat;
            {
                TTimeProviderGuard timeProvider(
                    MakeIntrusive<TSteppingTimeProvider>(
                        deadline,
                        TDuration::Zero()));
                RunStorageRatio(
                    snap,
                    true,
                    true,
                    &atDeadlineStat,
                    false);
            }
            AssertRatiosEqual(
                expected,
                db->Ssts,
                "VDisk full-batch deadline");
            ui64 totalRecords = 0;
            for (size_t i = 0; i < db->Ssts.size(); ++i) {
                UNIT_ASSERT_VALUES_UNEQUAL(
                    ratiosBeforeCalculation[i].Get(),
                    db->Ssts[i]->StorageRatio.Get().Get());
                totalRecords += db->Ssts[i]->Elements();
            }
            UNIT_ASSERT_VALUES_EQUAL(
                totalRecords,
                atDeadlineStat.SourceRecordsProcessed);
            UNIT_ASSERT_VALUES_EQUAL(
                1,
                hullCtx->StorageRatioGroup
                    .StorageRatioFullRecalculations()
                    .Val());
            const TInstant nextDeadline =
                *hullCtx->StorageRatioFullBatchNextCalculationTime;
            UNIT_ASSERT(nextDeadline > deadline);

            SetDueSsts(*db, {0});
            TVector<TSstRatioPtr> ratiosAfterNewSst;
            ratiosAfterNewSst.reserve(db->Ssts.size());
            for (const TLogoSstPtr& sst : db->Ssts) {
                ratiosAfterNewSst.push_back(sst->StorageRatio.Get());
            }

            TCalcStat newSstStat;
            {
                TTimeProviderGuard timeProvider(
                    MakeIntrusive<TSteppingTimeProvider>(
                        deadline + TDuration::MicroSeconds(1),
                        TDuration::Zero()));
                RunStorageRatio(
                    snap,
                    true,
                    true,
                    &newSstStat,
                    false);
            }
            UNIT_ASSERT_VALUES_EQUAL(0, newSstStat.SourceRecordsProcessed);
            for (size_t i = 0; i < db->Ssts.size(); ++i) {
                UNIT_ASSERT_VALUES_EQUAL(
                    ratiosAfterNewSst[i].Get(),
                    db->Ssts[i]->StorageRatio.Get().Get());
            }
            UNIT_ASSERT_VALUES_EQUAL(
                1,
                hullCtx->StorageRatioGroup
                    .StorageRatioFullRecalculations()
                    .Val());
            UNIT_ASSERT_VALUES_EQUAL(
                nextDeadline,
                *hullCtx->StorageRatioFullBatchNextCalculationTime);
        }

        Y_UNIT_TEST(StorageRatioFullBatchRecalculatesAllDisjointSstsViaLegacyFallback) {
            TStorageRatioTestDb db;
            AddGeneratedSst(db, 0, {1, 2, 3}, 1);
            AddGeneratedSst(db, 0, {101, 102, 103}, 2);
            AddGeneratedSst(db, 0, {201, 202, 203}, 3);
            db.Load();

            auto snap = db.Ds->GetIndexSnapshot();
            TTimeProviderGuard timeProvider(CreateDeterministicTimeProvider(1000));

            RunStorageRatio(snap, false);
            const auto expected = ReadRatios(db.Ssts);

            SetDueSsts(db, {0});
            TVector<TSstRatioPtr> ratiosBeforeCalculation;
            ratiosBeforeCalculation.reserve(db.Ssts.size());
            for (const TLogoSstPtr& sst : db.Ssts) {
                ratiosBeforeCalculation.push_back(sst->StorageRatio.Get());
            }

            TCalcStat fullBatchStat;
            RunStorageRatio(snap, true, true, &fullBatchStat);
            AssertRatiosEqual(expected, db.Ssts, "full batch disjoint fallback");

            ui64 totalRecords = 0;
            for (size_t i = 0; i < db.Ssts.size(); ++i) {
                UNIT_ASSERT_VALUES_UNEQUAL(
                    ratiosBeforeCalculation[i].Get(),
                    db.Ssts[i]->StorageRatio.Get().Get());
                totalRecords += db.Ssts[i]->Elements();
            }
            UNIT_ASSERT_VALUES_EQUAL(
                totalRecords,
                fullBatchStat.SourceRecordsProcessed);

            auto hullCtx = db.Context.GetHullCtx();
            UNIT_ASSERT_VALUES_EQUAL(
                1,
                hullCtx->StorageRatioGroup
                    .StorageRatioFullRecalculations()
                    .Val());
            UNIT_ASSERT_VALUES_EQUAL(
                1,
                hullCtx->StorageRatioGroup
                    .StorageRatioNonOverlappingFallbacks()
                    .Val());
            UNIT_ASSERT_VALUES_EQUAL(
                0,
                hullCtx->StorageRatioBatchGroup
                    .StorageRatioCalculations()
                    .Val());
        }

        Y_UNIT_TEST(StorageRatioAlgorithmsMatchScenarioMatrix) {
            {
                TStorageRatioTestDb db;
                AddGeneratedSst(db, 0, {1, 2, 3, 4}, 1);
                db.Load();
                AssertAlgorithmsEqual(db, true, "single L0, no Fresh, no barriers");
            }

            {
                TStorageRatioTestDb db;
                AddGeneratedSst(db, 0, {1, 3, 5, 7, 9}, 10);
                AddGeneratedSst(db, 0, {2, 3, 6, 7, 10}, 20);
                AddGeneratedSst(db, 0, {1, 4, 6, 8, 10}, 30);
                AddGeneratedSst(db, 0, {2, 4, 5, 8, 9}, 40);
                AddGeneratedSst(db, 0, {1, 2, 7, 8, 10}, 50);
                AddGeneratedSst(db, 0, {3, 4, 5, 6, 9}, 60);
                db.Load();
                db.AddFresh(MakeKey(0), CollectModeDefault, 100);
                db.AddFresh(MakeKey(6), CollectModeKeep, 101);
                db.AddFresh(MakeKey(11), CollectModeDoNotKeep, 102);
                AssertAlgorithmsEqual(db, true, "six overlapping L0 SSTs");
            }

            {
                TStorageRatioTestDb db;
                AddGeneratedSst(db, 0, {0, 3, 7, 10}, 70);
                AddGeneratedSst(db, 1, {1, 2, 3}, 71);
                AddGeneratedSst(db, 1, {4, 5, 6}, 72);
                AddGeneratedSst(db, 1, {8, 9}, 73);
                AddGeneratedSst(db, 2, {2, 4, 6, 8}, 74);
                AddGeneratedSst(db, 3, {1, 5, 9}, 75);
                db.Load();
                db.AddFresh(MakeKey(4), CollectModeKeep, 100);
                db.AddFresh(MakeKey(11), CollectModeDoNotKeep, 101);
                db.AddSoftBarrier(1, 0, 1, 6);
                AssertAlgorithmsEqual(
                    db,
                    true,
                    "multiple sorted levels and non-overlapping ranges");
            }

            for (bool allowKeepFlags : {false, true}) {
                for (bool allowGarbageCollection : {false, true}) {
                    for (ui32 barrierKind = 0; barrierKind < 3; ++barrierKind) {
                        TStorageRatioTestDb db(allowKeepFlags);
                        AddGeneratedSst(db, 0, {1, 2, 4, 7}, 80 + barrierKind);
                        AddGeneratedSst(db, 0, {1, 3, 4, 8}, 90 + barrierKind);
                        AddGeneratedSst(db, 1, {1, 2, 5, 9}, 100 + barrierKind);
                        db.Load();

                        db.AddFresh(MakeKey(1), CollectModeDefault, 100);
                        db.AddFresh(MakeKey(2), CollectModeKeep, 101);
                        db.AddFresh(MakeKey(4), CollectModeDoNotKeep, 102);
                        db.AddFresh(
                            MakeKey(10),
                            static_cast<ECollectMode>(CollectModeKeep | CollectModeDoNotKeep),
                            103);

                        if (barrierKind) {
                            db.AddBarrier(1, 0, 1, 5, barrierKind == 2);
                        }

                        const TString context = TStringBuilder()
                            << "allowKeepFlags# " << allowKeepFlags
                            << " allowGarbageCollection# " << allowGarbageCollection
                            << " barrierKind# " << barrierKind;
                        AssertAlgorithmsEqual(db, allowGarbageCollection, context);
                    }
                }
            }
        }

        Y_UNIT_TEST_TWIN(StorageRatioAlgorithmsMatchRandomizedSnapshots, useBTree) {
            constexpr ui64 seed = 0x6a09e667f3bcc909ULL;
            constexpr ui32 iterations = 64;
            TDeterministicRandom random(seed);

            for (ui32 iteration = 0; iteration < iterations; ++iteration) {
                const bool allowKeepFlags = random.Next(2);
                const bool allowGarbageCollection = random.Next(2);
                TStorageRatioTestDb db(allowKeepFlags, useBTree);

                const ui32 numSsts = 1 + random.Next(8);
                const ui32 levelLayout = random.Next(3);
                for (ui32 sstIndex = 0; sstIndex < numSsts; ++sstIndex) {
                    ui32 level = 0;
                    if (levelLayout == 1) {
                        level = sstIndex % 3 ? sstIndex + 1 : 0;
                    } else if (levelLayout == 2) {
                        level = sstIndex + 1;
                    }

                    const ui32 numRecords = 1 + random.Next(10);
                    TVector<bool> usedSteps(25, false);
                    TVector<ui32> steps;
                    steps.reserve(numRecords);
                    while (steps.size() < numRecords) {
                        const ui32 step = 1 + random.Next(24);
                        if (!usedSteps[step]) {
                            usedSteps[step] = true;
                            steps.push_back(step);
                        }
                    }

                    AddGeneratedSst(
                        db,
                        level,
                        steps,
                        iteration * 17 + sstIndex);
                }

                db.Load();

                const ui32 numFreshRecords = random.Next(13);
                TVector<bool> usedFreshSteps(29, false);
                for (ui32 freshIndex = 0; freshIndex < numFreshRecords; ++freshIndex) {
                    ui32 step;
                    do {
                        step = random.Next(29);
                    } while (usedFreshSteps[step]);
                    usedFreshSteps[step] = true;

                    db.AddFresh(
                        MakeKey(step),
                        static_cast<ECollectMode>(random.Next(4)),
                        100 + freshIndex);
                }

                const ui32 barrierKind = random.Next(3);
                if (barrierKind) {
                    db.AddBarrier(
                        1,
                        0,
                        1,
                        1 + random.Next(24),
                        barrierKind == 2);
                }

                const TString context = TStringBuilder()
                    << "random seed# " << seed
                    << " iteration# " << iteration
                    << " ssts# " << numSsts
                    << " Fresh# " << numFreshRecords
                    << " allowKeepFlags# " << allowKeepFlags
                    << " allowGarbageCollection# " << allowGarbageCollection
                    << " barrierKind# " << barrierKind;
                AssertAlgorithmsEqual(db, allowGarbageCollection, context);
            }
        }

        Y_UNIT_TEST(StorageRatioFeatureFlagSelectsAlgorithm) {
            auto db = MakeStorageRatioTestDb();
            auto snap = db->Ds->GetIndexSnapshot();
            TTimeProviderGuard timeProvider(CreateDeterministicTimeProvider(1000));

            TCalcStat perSstStat;
            RunStorageRatio(snap, false, true, &perSstStat);
            const auto expected = ReadRatios(db->Ssts);

            db->ResetRatios();
            TCalcStat batchStat;
            RunStorageRatio(snap, true, true, &batchStat);
            AssertRatiosEqual(expected, db->Ssts);
            UNIT_ASSERT_VALUES_EQUAL(1, batchStat.Seeks);
            UNIT_ASSERT(batchStat.Seeks < perSstStat.Seeks);
        }

        Y_UNIT_TEST_TWIN(StorageRatioFullBatchYieldsDuringScan, useBTree) {
            TStorageRatioTestDb db(true, useBTree);
            AddGeneratedSst(db, 0, {1, 1024}, 1);
            AddGeneratedSst(db, 0, {1, 1024}, 2);
            db.Load();
            // A Fresh-only gap must yield too, even with just four SST records.
            for (ui32 step = 2; step < 1024; ++step) {
                db.AddFresh(MakeKey(step), CollectModeKeep, step);
            }
            auto snap = db.Ds->GetIndexSnapshot();
            TTimeProviderGuard timeProvider(CreateDeterministicTimeProvider(1000));
            RunStorageRatio(snap, false);
            const auto expected = ReadRatios(db.Ssts);
            db.ResetRatios();

            snap.HullCtx->VCfg->FeatureFlags.SetEnableHullCompStorageRatioOptimization(true);
            snap.HullCtx->StorageRatioFullBatchNextCalculationTime = TInstant::Zero();
            TCalcStat stat;
            ui32 yields = 0;
            NHullComp::NTesting::RunInActorContext([&](auto& runtime) {
                NHullComp::TCompactionYield yield(TDuration::Zero(), [&] {
                    ++yields;
                    UNIT_ASSERT(stat.KeysProcessed > 0 && stat.KeysProcessed < 1024);
                    // Only complete ratios may be published after the scan finishes.
                    for (const auto& sst : db.Ssts) {
                        UNIT_ASSERT_VALUES_EQUAL(sst->StorageRatio.Get()->Time, TInstant::Zero());
                    }
                    runtime.AdvanceCurrentTime(
                        snap.HullCtx->HullCompStorageRatioMaxCalcDuration + TDuration::Seconds(1));
                });
                TStorageRatioStrategy(snap.HullCtx, snap.LogoBlobsSnap, snap.BarriersSnap.GetMemViewSnap(), true, &yield)
                    .Work(TCountingIteratorFactory(stat));
            });

            UNIT_ASSERT(yields > 0);
            AssertRatiosEqual(expected, db.Ssts, "full batch after yielding in a Fresh-only gap");
            UNIT_ASSERT_VALUES_EQUAL(stat.KeysProcessed, 1024);
            UNIT_ASSERT_VALUES_EQUAL(
                snap.HullCtx->StorageRatioBatchGroup.StorageRatioSstsCalculated().Val(), db.Ssts.size());
        }

        Y_UNIT_TEST(StorageRatioFullBatchIgnoresWallClockJumps) {
            auto db = MakeStorageRatioTestDb();
            auto snap = db->Ds->GetIndexSnapshot();

            {
                TTimeProviderGuard timeProvider(CreateDeterministicTimeProvider(1000));
                RunStorageRatio(snap, false);
            }
            const auto expected = ReadRatios(db->Ssts);

            SetDueSsts(*db, {0});
            TVector<TSstRatioPtr> ratiosBeforeCalculation;
            ratiosBeforeCalculation.reserve(db->Ssts.size());
            for (const TLogoSstPtr& sst : db->Ssts) {
                ratiosBeforeCalculation.push_back(sst->StorageRatio.Get());
            }

            {
                // Full batch must complete even if the wall clock jumps during calculation.
                TTimeProviderGuard timeProvider(
                    MakeIntrusive<TSteppingTimeProvider>(
                        TInstant::Seconds(1000),
                        TDuration::Seconds(2)));
                RunStorageRatio(snap, true);
            }

            for (size_t i = 0; i < db->Ssts.size(); ++i) {
                TSstRatioPtr ratio = db->Ssts[i]->StorageRatio.Get();
                UNIT_ASSERT_VALUES_UNEQUAL(
                    ratiosBeforeCalculation[i].Get(),
                    ratio.Get());
                AssertRatioEqual(
                    expected.at(db->Ssts[i].Get()),
                    *ratio,
                    db->Ssts[i]->FirstKey().ToString());
            }
            UNIT_ASSERT_VALUES_EQUAL(
                0,
                db->Context.GetHullCtx()
                    ->StorageRatioGroup
                    .StorageRatioTimeouts()
                    .Val());
            UNIT_ASSERT_VALUES_EQUAL(
                1,
                db->Context.GetHullCtx()
                    ->StorageRatioGroup
                    .StorageRatioFullRecalculations()
                    .Val());
            UNIT_ASSERT_VALUES_EQUAL(
                db->Ssts.size(),
                db->Context.GetHullCtx()
                    ->StorageRatioBatchGroup
                    .StorageRatioSstsCalculated()
                    .Val());
        }

        Y_UNIT_TEST(StorageRatioFullBatchStaggersFirstCalculationAfterRestart) {
            auto db = MakeStorageRatioTestDb();
            auto snap = db->Ds->GetIndexSnapshot();
            {
                TTimeProviderGuard timeProvider(CreateDeterministicTimeProvider(1000));
                RunStorageRatio(snap, false);
            }
            const auto expected = ReadRatios(db->Ssts);

            // Model a restart: ratios are not persisted and the VDisk-wide
            // schedule is not initialized yet.
            db->ResetRatios();
            UNIT_ASSERT(!snap.HullCtx->StorageRatioFullBatchNextCalculationTime);
            TVector<TSstRatioPtr> ratiosBeforeCalculation;
            ratiosBeforeCalculation.reserve(db->Ssts.size());
            for (const TLogoSstPtr& sst : db->Ssts) {
                ratiosBeforeCalculation.push_back(sst->StorageRatio.Get());
            }

            // The first run only seeds the staggered deadline; it does not scan.
            TCalcStat firstRunStat;
            {
                TTimeProviderGuard timeProvider(CreateDeterministicTimeProvider(1000));
                RunStorageRatio(snap, true, true, &firstRunStat, false);
            }
            UNIT_ASSERT_VALUES_EQUAL(0, firstRunStat.SourceRecordsProcessed);
            for (size_t i = 0; i < db->Ssts.size(); ++i) {
                UNIT_ASSERT_VALUES_EQUAL(
                    ratiosBeforeCalculation[i].Get(),
                    db->Ssts[i]->StorageRatio.Get().Get());
            }
            UNIT_ASSERT(snap.HullCtx->StorageRatioFullBatchNextCalculationTime.has_value());
            const TInstant deadline = *snap.HullCtx->StorageRatioFullBatchNextCalculationTime;
            UNIT_ASSERT(deadline > TInstant::Seconds(1000));
            UNIT_ASSERT(deadline <= TInstant::Seconds(1000) +
                snap.HullCtx->HullCompStorageRatioCalcPeriod);

            // At the deadline the whole database is scanned in one batch.
            TCalcStat deadlineStat;
            {
                TTimeProviderGuard timeProvider(
                    MakeIntrusive<TSteppingTimeProvider>(deadline, TDuration::Zero()));
                RunStorageRatio(snap, true, true, &deadlineStat, false);
            }
            AssertRatiosEqual(expected, db->Ssts);
            UNIT_ASSERT(*snap.HullCtx->StorageRatioFullBatchNextCalculationTime > deadline);
        }

        Y_UNIT_TEST(StorageRatioFullBatchCreatesEssenceOnlyWhenDue) {
            auto db = MakeStorageRatioTestDb();
            auto snap = db->Ds->GetIndexSnapshot();
            TTimeProviderGuard timeProvider(CreateDeterministicTimeProvider(1000));
            snap.HullCtx->VCfg->FeatureFlags.SetEnableHullCompStorageRatioOptimization(true);
            snap.HullCtx->StorageRatioFullBatchNextCalculationTime = TInstant::Seconds(2000);
            TCalcStat stat;
            NHullComp::NTesting::RunInActorContext([&](auto&) {
                TStorageRatioStrategy strategy(snap.HullCtx, snap.LogoBlobsSnap, snap.BarriersSnap.GetMemViewSnap(), true);
                UNIT_ASSERT_VALUES_EQUAL(stat.EssenceCreations, 0);
                strategy.Work(TCountingIteratorFactory(stat));
                UNIT_ASSERT_VALUES_EQUAL(stat.EssenceCreations, 0);
                UNIT_ASSERT_VALUES_EQUAL(stat.KeysProcessed, 0);
                snap.HullCtx->StorageRatioFullBatchNextCalculationTime = TInstant::Seconds(1000);
                strategy.Work(TCountingIteratorFactory(stat));
                UNIT_ASSERT_VALUES_EQUAL(stat.EssenceCreations, 1);
                UNIT_ASSERT(stat.KeysProcessed > 0);

                strategy.Work(TCountingIteratorFactory(stat));
                UNIT_ASSERT_VALUES_EQUAL(stat.EssenceCreations, 1);
                snap.HullCtx->StorageRatioFullBatchNextCalculationTime = TInstant::Seconds(1000);
                strategy.Work(TCountingIteratorFactory(stat));
                UNIT_ASSERT_VALUES_EQUAL(stat.EssenceCreations, 2);
            });
        }

        Y_UNIT_TEST(StorageRatioDisjointFallbackCompletesPastCalculationDuration) {
            TStorageRatioTestDb db;
            AddGeneratedSst(db, 0, {1, 2}, 1);
            AddGeneratedSst(db, 0, {10, 20}, 2);
            db.Load();
            auto snap = db.Ds->GetIndexSnapshot();
            TTimeProviderGuard timeProvider(CreateDeterministicTimeProvider(1000));
            snap.HullCtx->VCfg->FeatureFlags.SetEnableHullCompStorageRatioOptimization(true);
            snap.HullCtx->StorageRatioFullBatchNextCalculationTime = TInstant::Zero();
            NHullComp::NTesting::RunInActorContext([&](auto& runtime) {
                TCalcStat stat;
                TStorageRatioStrategy(snap.HullCtx, snap.LogoBlobsSnap, snap.BarriersSnap.GetMemViewSnap(), true)
                    .Work(TCountingIteratorFactory(stat, [&] {
                        runtime.AdvanceCurrentTime(snap.HullCtx->HullCompStorageRatioMaxCalcDuration + TDuration::Seconds(1));
                    }));
                UNIT_ASSERT_VALUES_EQUAL(stat.SourceRecordsProcessed, 4);
                UNIT_ASSERT_VALUES_EQUAL(snap.HullCtx->StorageRatioGroup.StorageRatioTimeouts().Val(), 0);
                UNIT_ASSERT_VALUES_EQUAL(snap.HullCtx->StorageRatioGroup.StorageRatioFullRecalculations().Val(), 1);
                UNIT_ASSERT_VALUES_EQUAL(snap.HullCtx->StorageRatioPerSstGroup.StorageRatioSstsCalculated().Val(), 2);
            });
        }

        Y_UNIT_TEST(StorageRatioLegacyStillRespectsCalculationDuration) {
            auto db = MakeStorageRatioTestDb();
            auto snap = db->Ds->GetIndexSnapshot();

            {
                TTimeProviderGuard timeProvider(
                    CreateDeterministicTimeProvider(1000));
                RunStorageRatio(snap, false);
            }
            const auto expected = ReadRatios(db->Ssts);

            SetDueSsts(*db, {0, 1, 2});
            TVector<TSstRatioPtr> ratiosBeforeCalculation;
            ratiosBeforeCalculation.reserve(db->Ssts.size());
            for (const TLogoSstPtr& sst : db->Ssts) {
                ratiosBeforeCalculation.push_back(sst->StorageRatio.Get());
            }

            {
                TTimeProviderGuard timeProvider(CreateDeterministicTimeProvider(1000));
                NHullComp::NTesting::RunInActorContext([&](auto& runtime) {
                    TCalcStat stat;
                    TCountingIteratorFactory iterators(stat, [&] {
                        // The calculation budget uses the actor's monotonic clock.
                        runtime.AdvanceCurrentTime(TDuration::Seconds(2));
                    });
                    TStorageRatioStrategy(
                        snap.HullCtx, snap.LogoBlobsSnap, snap.BarriersSnap.GetMemViewSnap(), true).Work(iterators);
                });
            }

            size_t publishedRatios = 0;
            for (size_t i = 0; i < db->Ssts.size(); ++i) {
                TSstRatioPtr ratio = db->Ssts[i]->StorageRatio.Get();
                if (ratiosBeforeCalculation[i].Get() != ratio.Get()) {
                    ++publishedRatios;
                    AssertRatioEqual(
                        expected.at(db->Ssts[i].Get()),
                        *ratio,
                        db->Ssts[i]->FirstKey().ToString());
                }
            }
            UNIT_ASSERT(publishedRatios > 0);
            UNIT_ASSERT(publishedRatios < db->Ssts.size());
            UNIT_ASSERT_VALUES_EQUAL(
                1,
                db->Context.GetHullCtx()
                    ->StorageRatioGroup
                    .StorageRatioTimeouts()
                    .Val());
            UNIT_ASSERT_VALUES_EQUAL(
                0,
                db->Context.GetHullCtx()
                    ->StorageRatioGroup
                    .StorageRatioFullRecalculations()
                    .Val());
        }

    }

} // NKikimr
