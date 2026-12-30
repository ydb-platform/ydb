#pragma once

#include "defs.h"
#include "hulldb_compstrat_defs.h"
#include "hulldb_compstrat_ratio_batch.h"
#include "hulldb_compstrat_ratio_iterators.h"
#include "hulldb_compstrat_ratio_stat.h"
#include "hulldb_compstrat_yield.h"
#include <ydb/core/blobstorage/vdisk/hulldb/hull_ds_all_snap.h>
#include <ydb/core/blobstorage/vdisk/hulldb/generic/blobstorage_hullmergeits.h>
#include <util/digest/numeric.h>

#include <functional>

namespace NKikimr {
    namespace NHullComp {

        ////////////////////////////////////////////////////////////////////////////
        // NHullComp::TStrategyStorageRatio
        ////////////////////////////////////////////////////////////////////////////
        template <class TKey, class TMemRec>
        class TStrategyStorageRatio {
        public:
            using TLevelIndexSnapshot = ::NKikimr::TLevelIndexSnapshot<TKey, TMemRec>;
            typedef ::NKikimr::TLevelSliceSnapshot<TKey, TMemRec> TLevelSliceSnapshot;
            typedef typename TLevelSliceSnapshot::TSstIterator TSstIterator;
            typedef ::NKikimr::TLevelSegment<TKey, TMemRec> TLevelSegment;
            typedef TIntrusivePtr<TLevelSegment> TLevelSegmentPtr;
            typedef typename TLevelSegment::TLevelSstPtr TLevelSstPtr;
            typedef typename TLevelSegment::TMemIterator TMemIterator;
            typedef typename TLevelIndexSnapshot::TForwardIterator TLevelIt;
            typedef ::NKikimr::TIndexRecordMerger<TKey, TMemRec> TIndexRecordMerger;

            TStrategyStorageRatio(TIntrusivePtr<THullCtx> hullCtx,
                                  const TLevelIndexSnapshot &levelSnap,
                                  NBarriers::TMemViewSnap barriersMemViewSnap,
                                  bool allowGarbageCollection,
                                  TCompactionYield* yield = nullptr)
                : HullCtx(std::move(hullCtx))
                , LevelSnap(levelSnap)
                , BarriersMemViewSnap(std::move(barriersMemViewSnap))
                , AllowGarbageCollection(allowGarbageCollection)
                , Yield(yield)
            {}


            void Work() {
                Work(TStorageRatioIteratorFactory<TKey, TMemRec>{});
            }

            template <class TIteratorFactory>
            void Work(const TIteratorFactory& iterators) {
                const bool optimizationEnabled = HullCtx->VCfg->FeatureFlags
                    .GetEnableHullCompStorageRatioOptimization();
                TInstant startTime(TAppData::TimeProvider->Now());
                const auto monotonicStart = TActivationContext::Monotonic();
                const TDuration suspendedBefore = Yield ? Yield->GetSuspendedTime() : TDuration::Zero();
                TStat stat;
                bool fullBatchScheduled = false;
                if (optimizationEnabled) {
                    if (TFullBatch::IsCalculationDue(*HullCtx, startTime)) {
                        fullBatchScheduled = true;
                        BarriersEssence = iterators.TakeBarriersEssence(HullCtx, BarriersMemViewSnap);
                        UpdateStorageRatioForDbFullBatch(startTime, stat, iterators);
                    }
                } else {
                    HullCtx->StorageRatioFullBatchNextCalculationTime.reset();
                    BarriersEssence = iterators.TakeBarriersEssence(HullCtx, BarriersMemViewSnap);
                    UpdateStorageRatioForDb(startTime, stat, iterators);
                }

                TInstant finishTime(TAppData::TimeProvider->Now());
                if (fullBatchScheduled) {
                    TFullBatch::ScheduleNextCalculation(*HullCtx, finishTime);
                }

                // Report the time this pass actually ran, not the time the
                // coroutine spent suspended between turns.
                const TDuration wall = TActivationContext::Monotonic() - monotonicStart;
                const TDuration suspended = Yield ? Yield->GetSuspendedTime() - suspendedBefore : TDuration::Zero();
                const TDuration elapsed = wall > suspended ? wall - suspended : TDuration::Zero();
                stat.AccountMetrics(*HullCtx, optimizationEnabled, elapsed);
                if (HullCtx->VCtx->ActorSystem) {
                    YDB_LOG_DEBUG_CTX_COMP(*HullCtx->VCtx->ActorSystem, NKikimrServices::BS_HULLCOMP,
                            VDISKP(HullCtx->VCtx->VDiskLogPrefix,
                                "%s: StorageRatio: timeSpent# %s suspended# %s stat# %s",
                                PDiskSignatureForHullDbKey<TKey>().ToString().data(),
                                elapsed.ToString().data(), suspended.ToString().data(),
                                stat.ToString().data()));
                }

                BarriersEssence.Reset();
            }

        private:
            TIntrusivePtr<THullCtx> HullCtx;
            const TLevelIndexSnapshot &LevelSnap;
            NBarriers::TMemViewSnap BarriersMemViewSnap;
            TIntrusivePtr<TBarriersSnapshot::TBarriersEssence> BarriersEssence;
            const bool AllowGarbageCollection;
            TCompactionYield* const Yield;

            using TStat = TStorageRatioStat;
            using TFullBatch = TStorageRatioFullBatch<TKey, TMemRec>;

            struct TTimeSst {
                TInstant NextCalculationTime;
                TLevelSstPtr LevelSstPtr;

                TTimeSst(TInstant nextCalculationTime, const TLevelSstPtr &p)
                    : NextCalculationTime(nextCalculationTime)
                    , LevelSstPtr(p)
                {}

                bool operator < (const TTimeSst &s) const {
                    return NextCalculationTime < s.NextCalculationTime;
                }
            };

            static ui64 GetSstId(const TLevelSstPtr &p) {
                return p.SstPtr->AssignedSstId ? p.SstPtr->AssignedSstId : p.SstPtr->VolatileOrderId;
            }

            static TDuration GetInitialRecalculationAge(const TLevelSstPtr &p, TDuration calcPeriod) {
                const ui64 calcPeriodSeconds = calcPeriod.Seconds();
                if (!calcPeriodSeconds) {
                    return calcPeriod;
                }

                return TDuration::Seconds(IntHash(GetSstId(p)) % calcPeriodSeconds);
            }

            static TInstant GetInitialCalculationTime(const TLevelSstPtr &p, TInstant startTime, TDuration calcPeriod) {
                const TInstant createTime = p.SstPtr->Info.CTime;
                if (createTime != TInstant::Zero() && startTime < createTime + calcPeriod) {
                    return createTime;
                }

                return startTime - GetInitialRecalculationAge(p, calcPeriod);
            }

            static TInstant GetCalculationTime(const TLevelSstPtr &p, TInstant startTime, TDuration calcPeriod) {
                TInstant calculationTime = p.SstPtr->StorageRatio.GetCalculationTime();
                if (calculationTime != TInstant::Zero()) {
                    return calculationTime;
                }

                TSstRatioPtr ratio = p.SstPtr->StorageRatio.Get();
                const TInstant initialCalculationTime = GetInitialCalculationTime(p, startTime, calcPeriod);
                if (!ratio) {
                    p.SstPtr->StorageRatio.SetCalculationTime(initialCalculationTime);
                    return initialCalculationTime;
                }

                if (ratio->Time == TInstant::Zero()) {
                    return TInstant::Zero();
                }

                p.SstPtr->StorageRatio.SetCalculationTime(ratio->Time);
                return ratio->Time;
            }

            static TInstant GetNextCalculationTime(const TLevelSstPtr &p, TInstant startTime, TDuration calcPeriod) {
                return GetCalculationTime(p, startTime, calcPeriod) + calcPeriod;
            }

            void OrderSstByStorageRatioTime(TVector<TTimeSst> &vec, TInstant startTime, TDuration calcPeriod) {
                vec.clear();
                TSstIterator it(&LevelSnap.SliceSnap);
                it.SeekToFirst();
                while (it.Valid()) {
                    CheckCompactionYield(Yield);
                    TLevelSstPtr p = it.Get();
                    vec.push_back(TTimeSst(GetNextCalculationTime(p, startTime, calcPeriod), p));
                    it.Next();
                }
                Sort(vec.begin(), vec.end());
            }

            template <class TIteratorFactory>
            void UpdateStorageRatioForDb(TInstant startTime, TStat &stat, const TIteratorFactory& iterators) {
                const auto calcStart = TActivationContext::Monotonic();
                const TDuration suspendedBefore = Yield ? Yield->GetSuspendedTime() : TDuration::Zero();
                const TDuration &calcPeriod = HullCtx->HullCompStorageRatioCalcPeriod;
                const TDuration &calcDuration = HullCtx->HullCompStorageRatioMaxCalcDuration;

                // order all ssts (including level 0) by storage ratio calculation time
                TVector<TTimeSst> vec;
                vec.reserve(1000u);
                OrderSstByStorageRatioTime(vec, startTime, calcPeriod);

                // calculate storage ratio, don't spend much time on it, skip ssts that are actualized
                for (const auto &x : vec) {
                    CheckCompactionYield(Yield);
                    if (startTime >= x.NextCalculationTime) {
                        TSstRatioPtr newRatio = CalculateSstRatio(x.LevelSstPtr.SstPtr, startTime, iterators);
                        x.LevelSstPtr.SstPtr->StorageRatio.Set(newRatio, newRatio->Time);
                        stat.SstsChecked++;
                    } else {
                        stat.BreakedActualRatio = true;
                        break;
                    }

                    // avoid spending too much time on storage ratio calculation
                    const auto now = TActivationContext::Monotonic();
                    const TDuration suspended = Yield ? Yield->GetSuspendedTime() - suspendedBefore : TDuration::Zero();
                    // Queueing between coroutine turns must not consume the calculation budget.
                    if (now - suspended > calcStart + calcDuration) {
                        stat.BreakedTimeout = true;
                        break;
                    }
                }
            }

            template <class TIteratorFactory>
            void UpdateStorageRatioForDbFullBatch(TInstant startTime, TStat& stat, const TIteratorFactory& iterators) {
                TFullBatch batch(
                    HullCtx,
                    LevelSnap,
                    *BarriersEssence,
                    AllowGarbageCollection,
                    Yield);
                batch.Calculate(
                    startTime,
                    stat,
                    [this, startTime, &iterators](const TLevelSegmentPtr& sst) {
                        return CalculateSstRatio(sst, startTime, iterators);
                    },
                    iterators);
            }

            template <class TIteratorFactory>
            TSstRatioPtr CalculateSstRatio(TLevelSegmentPtr sst, TInstant now, const TIteratorFactory& iterators) {
                return iterators.WithSstIterators(HullCtx, LevelSnap, sst, [this, now](auto& subsIt, auto& dbIt) {
                    return this->CalculateSstRatio(now, subsIt, dbIt);
                });
            }

            template <class TSubsIterator, class TDbIterator>
            TSstRatioPtr CalculateSstRatio(TInstant now, TSubsIterator& subsIt, TDbIterator& dbIt) {
                TSstRatioPtr r = MakeIntrusive<TSstRatio>(now);
                TSstRatio *ratio = r.Get();
                ratio->InlinableHugeDataKeep = 0;

                subsIt.SeekToFirst();

                struct TSstRecordMerger : TIndexRecordMerger {
                    using TIndexRecordMerger::TIndexRecordMerger;
                    TDiskDataExtractor DiskData;

                    void AddFromSegment(const TMemRec& memRec, const TDiskPart* outbound, const TKey& key,
                            ui64 circaLsn, const void* segment) {
                        TIndexRecordMerger::AddFromSegment(memRec, outbound, key, circaLsn, segment);
                        memRec.GetDiskData(&DiskData, outbound);
                    }
                };

                using TDbRecordMerger = TStorageRatioDbMerger<TKey, TMemRec>;
                auto doMerge = [this, ratio](const TKey& key, const TSstRecordMerger& subsMerger,
                        const TDbRecordMerger& dbMerger) {
                    CheckCompactionYield(Yield);
                    // calculate item's parameters
                    const ui64 indexItemByteSize = sizeof(TKey) + sizeof(TMemRec);
                    const ui64 inplacedDataSize = subsMerger.DiskData.GetInplacedDataSize();
                    const ui64 hugeDataSize = subsMerger.DiskData.GetHugeDataSize();
                    // update ratio
                    ratio->IndexItemsTotal++;
                    ratio->IndexBytesTotal += indexItemByteSize;
                    ratio->InplacedDataTotal += inplacedDataSize;
                    ratio->HugeDataTotal += hugeDataSize;
                    // calculate keep status
                    bool allowKeepFlags = HullCtx->AllowKeepFlags;
                    NGc::TKeepStatus keep = BarriersEssence->Keep(key, dbMerger.GetMemRec(),
                        {subsMerger.GetNumKeepFlags(), subsMerger.GetNumDoNotKeepFlags(), dbMerger.GetNumKeepFlags(),
                        dbMerger.GetNumDoNotKeepFlags()}, allowKeepFlags, AllowGarbageCollection);
                    if (keep.KeepIndex) {
                        // calculate index overhead
                        ratio->IndexItemsKeep++;
                        ratio->IndexBytesKeep += indexItemByteSize;
                    }
                    if (keep.KeepData) {
                        // calculate data overhead
                        ratio->InplacedDataKeep += inplacedDataSize;
                        ratio->HugeDataKeep += hugeDataSize;
                        *ratio->InlinableHugeDataKeep += dbMerger.GetInlinableHugeDataKeep(inplacedDataSize, hugeDataSize);
                    }
                };

                auto crash = [ratio, this] (const TSubsIterator &subsIt, const TDbIterator &dbIt) {
                    TStringStream str;
                    str << MergeIteratorWithWholeDbDefaultCrashReport(HullCtx->VCtx->VDiskLogPrefix,
                                                                      subsIt, dbIt);
                    str << " Ratio:   " << ratio->ToString() << "\n";
                    return str.Str();
                };

                MergeIteratorWithWholeDb<TDbRecordMerger, TSstRecordMerger>(
                            HullCtx->VCtx->Top->GType, subsIt, dbIt, doMerge, crash);
                return r;
            }
        };

    } // NHullComp
} // NKikimr
