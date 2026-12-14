#pragma once

#include "defs.h"
#include "hulldb_compstrat_defs.h"
#include "hulldb_compstrat_yield.h"
#include <ydb/core/blobstorage/vdisk/hulldb/hull_ds_all_snap.h>
#include <ydb/core/blobstorage/vdisk/hulldb/generic/blobstorage_hullmergeits.h>
#include <util/digest/numeric.h>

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
                                  TIntrusivePtr<TBarriersSnapshot::TBarriersEssence> &&barriersEssence,
                                  bool allowGarbageCollection,
                                  TCompactionYield* yield = nullptr)
                : HullCtx(std::move(hullCtx))
                , LevelSnap(levelSnap)
                , BarriersEssence(std::move(barriersEssence))
                , AllowGarbageCollection(allowGarbageCollection)
                , Yield(yield)
            {}


            void Work() {
                TInstant startTime(TAppData::TimeProvider->Now());
                TStat stat;
                UpdateStorageRatioForDb(startTime, stat);
                TInstant finishTime(TAppData::TimeProvider->Now());
                if (HullCtx->VCtx->ActorSystem) {
                    YDB_LOG_DEBUG_CTX_COMP(*HullCtx->VCtx->ActorSystem, NKikimrServices::BS_HULLCOMP, VDISKP(HullCtx->VCtx->VDiskLogPrefix, "%s: StorageRatio: timeSpent# %s stat# %s", PDiskSignatureForHullDbKey<TKey>().ToString().data(), (finishTime - startTime).ToString().data(), stat.ToString().data()));
                }

                BarriersEssence.Reset();
            }

        private:
            TIntrusivePtr<THullCtx> HullCtx;
            const TLevelIndexSnapshot &LevelSnap;
            TIntrusivePtr<TBarriersSnapshot::TBarriersEssence> BarriersEssence;
            const bool AllowGarbageCollection;
            TCompactionYield* const Yield;

            struct TStat {
                ui32 SstsChecked = 0;
                bool BreakedActualRatio = false;
                bool BreakedTimeout = false;

                TString ToString() const {
                    auto bool2str = [] (bool v) { return v ? "true" : "false"; };
                    return Sprintf("{SstsChecked# %" PRIu32 " BreakedActualRatio# %s "
                                   "BreakedTimeout# %s}", SstsChecked, bool2str(BreakedActualRatio),
                                   bool2str(BreakedTimeout));
                }
            };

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

            void UpdateStorageRatioForDb(TInstant startTime, TStat &stat) {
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
                        TSstRatioPtr newRatio = CalculateSstRatio(x.LevelSstPtr.SstPtr, startTime);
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

                BarriersEssence.Reset();
            }

            TSstRatioPtr CalculateSstRatio(TLevelSegmentPtr sst, TInstant now) {
                TSstRatioPtr r = MakeIntrusive<TSstRatio>(now);
                TSstRatio *ratio = r.Get();
                ratio->InlinableHugeDataKeep = 0;

                // the subset we processing
                TMemIterator subsIt(sst.Get());
                subsIt.SeekToFirst();
                // for the whole level index
                TLevelIt dbIt(HullCtx, &LevelSnap);

                struct TSstRecordMerger : TIndexRecordMerger {
                    using TIndexRecordMerger::TIndexRecordMerger;
                    TDiskDataExtractor DiskData;

                    void AddFromSegment(const TMemRec& memRec, const TDiskPart* outbound, const TKey& key,
                            ui64 circaLsn, const void* segment) {
                        TIndexRecordMerger::AddFromSegment(memRec, outbound, key, circaLsn, segment);
                        memRec.GetDiskData(&DiskData, outbound);
                    }
                };

                // The data of every SST holding the key, this one included; Fresh, which no compaction of SSTs
                // merges, is left out.
                struct TDbRecordMerger : TIndexRecordMerger {
                    using TIndexRecordMerger::TIndexRecordMerger;
                    using TRecordMergerBase<TKey, TMemRec>::GType;
                    NMatrix::TVectorType HugeParts{0, static_cast<ui8>(GType.TotalPartCount())};
                    NMatrix::TVectorType CommonInlineParts = ~HugeParts;
                    ui64 HugeDataSize = 0;

                    void Clear() {
                        TIndexRecordMerger::Clear();
                        HugeParts.Clear();
                        CommonInlineParts = ~HugeParts;
                        HugeDataSize = 0;
                    }

                    void AddFromSegment(const TMemRec& memRec, const TDiskPart* outbound, const TKey& key,
                            ui64 circaLsn, const void* segment) {
                        TIndexRecordMerger::AddFromSegment(memRec, outbound, key, circaLsn, segment);
                        TDiskDataExtractor diskData;
                        memRec.GetDiskData(&diskData, outbound);
                        if (diskData.GetInplacedDataSize()) {
                            CommonInlineParts &= memRec.GetLocalParts(GType);
                        } else if (const ui32 size = diskData.GetHugeDataSize()) {
                            HugeParts |= memRec.GetLocalParts(GType);
                            HugeDataSize += size;
                        }
                    }
                };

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
                        // Any inline SST can be the only one in a merge with the huge parts. If every
                        // such SST already holds them all, the merge writes no extra inline data.
                        if (!dbMerger.CommonInlineParts.IsSupersetOf(dbMerger.HugeParts)) {
                            *ratio->InlinableHugeDataKeep += inplacedDataSize ? dbMerger.HugeDataSize : hugeDataSize;
                        }
                    }
                };

                auto crash = [ratio, this] (const TMemIterator &subsIt, const TLevelIt &dbIt) {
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
