#pragma once

#include "defs.h"
#include "hulldb_compstrat_utils.h"
#include <util/generic/algorithm.h>

namespace NKikimr {
    namespace NHullComp {

        ////////////////////////////////////////////////////////////////////////////
        // NHullComp::TStrategyEmergency
        // Pick a small SST set whose estimated output fits FreeChunksBudget and
        // is expected to free index chunks (or a chunk of huge-blob garbage).
        // In emergency mode Level 0 is a source too: Balance, which otherwise
        // drains it, is skipped there.
        ////////////////////////////////////////////////////////////////////////////
        template <class TKey, class TMemRec>
        class TStrategyEmergency {
        public:
            using TTask = ::NKikimr::NHullComp::TTask<TKey, TMemRec>;
            using TLevelSegment = ::NKikimr::TLevelSegment<TKey, TMemRec>;
            using TLevelSegmentPtr = TIntrusivePtr<TLevelSegment>;
            using TLevelIndexSnapshot = ::NKikimr::TLevelIndexSnapshot<TKey, TMemRec>;
            using TLevelSliceSnapshot = ::NKikimr::TLevelSliceSnapshot<TKey, TMemRec>;
            using TSortedLevel = typename TLevelSliceSnapshot::TSortedLevel;
            using TSegments = typename TLevelSliceSnapshot::TSegments;
            using TUtils = ::NKikimr::NHullComp::TUtils<TKey, TMemRec>;
            using TSstLiveData = typename TUtils::TSstLiveData;

            TStrategyEmergency(
                    TIntrusivePtr<THullCtx> hullCtx,
                    const TSelectorParams &params,
                    const TLevelIndexSnapshot &levelSnap,
                    TTask *task)
                : HullCtx(std::move(hullCtx))
                , Params(params)
                , LevelSnap(levelSnap)
                , Task(task)
                , MaxSsts(ui32(HullCtx->VCfg->HullCompEmergencyMaxSsts))
                , ChunkSize(HullCtx->ChunkSize)
            {}

            EAction Select() {
                TInstant startTime(TAppData::TimeProvider->Now());
                EAction action = ActNothing;
                if (MaxSsts > 0) {
                    action = Choose();
                }
                if (action != ActNothing) {
                    Task->SetupAction(action);
                    Task->SelectStrategy = ESelectStrategy::Emergency;
                }

                TInstant finishTime(TAppData::TimeProvider->Now());
                if (HullCtx->VCtx->ActorSystem) {
                    YDB_LOG_CTX_COMP(*HullCtx->VCtx->ActorSystem,
                        action == ActNothing ? NLog::PRI_DEBUG : NLog::PRI_INFO,
                        NKikimrServices::BS_HULLCOMP,
                        VDISKP(HullCtx->VCtx->VDiskLogPrefix,
                            "%s: Emergency: action# %s timeSpent# %s budget# %" PRIu32
                            " maxSsts# %" PRIu32 " candidate# %s",
                            PDiskSignatureForHullDbKey<TKey>().ToString().data(),
                            ActionToStr(action),
                            (finishTime - startTime).ToString().data(),
                            Params.FreeChunksBudget,
                            MaxSsts,
                            Best.ToString().data()));
                }
                return action;
            }

        private:
            struct TLess {
                bool operator()(const TKey &key, const TLevelSegmentPtr &ptr) const {
                    return key < ptr->FirstKey();
                }
                bool operator()(const TLevelSegmentPtr &ptr, const TKey &key) const {
                    return ptr->FirstKey() < key;
                }
            };

            struct TCandidate {
                enum class EKind {
                    None,
                    Pack,
                    Squeeze,
                    CrossLevel,
                    Level0,
                };

                EKind Kind = EKind::None;
                ui32 TargetLevel = 0;
                ui32 SrcLevel = 0;
                ui32 InputChunks = 0;
                ui32 OutputChunks = 0;
                ui32 StripeBlocksAllocated = 0;
                ui32 StripeBlocksReleased = 0;
                ui64 HugeGarbage = 0;
                typename TSegments::const_iterator SrcFirst{};
                typename TSegments::const_iterator SrcLast{};
                typename TSegments::const_iterator NextFirst{};
                typename TSegments::const_iterator NextLast{};

                i64 NetIndexChunks() const {
                    return i64(InputChunks) - i64(OutputChunks);
                }

                bool BetterThan(const TCandidate &o) const {
                    if (NetIndexChunks() != o.NetIndexChunks()) {
                        return NetIndexChunks() > o.NetIndexChunks();
                    }
                    if (HugeGarbage != o.HugeGarbage) {
                        return HugeGarbage > o.HugeGarbage;
                    }
                    return OutputChunks < o.OutputChunks;
                }

                TString ToString() const {
                    TStringStream str;
                    str << "{Kind# ";
                    switch (Kind) {
                        case EKind::None: str << "None"; break;
                        case EKind::Pack: str << "Pack"; break;
                        case EKind::Squeeze: str << "Squeeze"; break;
                        case EKind::CrossLevel: str << "CrossLevel"; break;
                        case EKind::Level0: str << "Level0"; break;
                    }
                    str << " SrcLevel# " << SrcLevel
                        << " TargetLevel# " << TargetLevel
                        << " InputChunks# " << InputChunks
                        << " OutputChunks# " << OutputChunks
                        << " StripeBlocksAllocated# " << StripeBlocksAllocated
                        << " StripeBlocksReleased# " << StripeBlocksReleased
                        << " HugeGarbage# " << HugeGarbage
                        << "}";
                    return str.Str();
                }
            };

            TIntrusivePtr<THullCtx> HullCtx;
            const TSelectorParams &Params;
            const TLevelIndexSnapshot &LevelSnap;
            TTask *Task;
            const ui32 MaxSsts;
            const ui32 ChunkSize;
            // Level 0 SSTs of the snapshot in write order; Level0 candidates point into it.
            TSegments Level0Ssts;
            TCandidate Best;

            bool FitsBudget(ui32 outputChunks) const {
                return outputChunks <= Params.FreeChunksBudget;
            }

            bool IsUseful(const TCandidate &c) const {
                return c.NetIndexChunks() > 0 || c.HugeGarbage >= ChunkSize;
            }

            void Consider(TCandidate &&c) {
                if (c.Kind == TCandidate::EKind::None) {
                    return;
                }
                if (!FitsBudget(c.OutputChunks) || !IsUseful(c)) {
                    return;
                }
                if (Best.Kind == TCandidate::EKind::None || c.BetterThan(Best)) {
                    Best = std::move(c);
                }
            }

<<<<<<< HEAD
            void AddRangeMetrics(
                    typename TSegments::const_iterator first,
                    typename TSegments::const_iterator last,
                    ui32 &inputChunks,
                    ui32 &stripeBlocks,
                    ui64 &keepBytes,
                    ui64 &hugeGarbage) const
            {
                for (auto it = first; it != last; ++it) {
                    inputChunks += TUtils::SstInputChunks(**it);
                    stripeBlocks += TUtils::SstReleasedStripeBlocks(**it, Params.AppendBlockSize);
                    keepBytes += TUtils::SstKeepBytes(**it);
                    hugeGarbage += TUtils::SstHugeGarbageBytes(**it);
=======
            // Live huge payload a merge of the input SSTs writes inline (see TSstLiveData): a blob with inline
            // parts in one of them and huge parts in another one. Only SSTs with overlapping key ranges can share a
            // blob. Of two bounds the lesser one counts:
            // - the live huge payload of each SST that overlaps another one with live inline data;
            // - the storage ratio's count for each SST that overlaps another one, which goes by keys, or, for an
            //   SST not counted yet, its share of the first bound plus, if it has live inline data, the live huge
            //   payload of the SSTs it overlaps.
            // Of two SSTs with a blob in common, the one counted later was counted with the other one in the index,
            // so the second bound takes the blob into account even if the earlier count does not.
            class TInlinedHuge {
                struct TInput {
                    TKey FirstKey;
                    TKey LastKey;
                    TSstLiveData Live;
                    bool Overlaps = false; // with another input
                    bool MeetsInplaced = false; // overlaps another input with live inline data
                    ui64 OverlappedHugeBytes = 0; // live huge payload of the inputs it overlaps
                };

                std::vector<TInput> Inputs;

            public:
                void Add(const TLevelSegment &sst) {
                    TInput x{sst.FirstKey(), sst.LastKey(), TUtils::SstLiveData(sst)};
                    for (TInput &y : Inputs) {
                        if (x.LastKey < y.FirstKey || y.LastKey < x.FirstKey) {
                            continue;
                        }
                        x.Overlaps = y.Overlaps = true;
                        x.MeetsInplaced |= y.Live.Inplaced;
                        y.MeetsInplaced |= x.Live.Inplaced;
                        x.OverlappedHugeBytes += y.Live.HugeBytes;
                        y.OverlappedHugeBytes += x.Live.HugeBytes;
                    }
                    Inputs.push_back(std::move(x));
>>>>>>> 98a6b36d456 (Let emergency compaction rewrite VDisk Level 0 (#62771))
                }

                ui64 Bytes() const {
                    ui64 byRanges = 0;
                    ui64 byKeys = 0;
                    for (const TInput &x : Inputs) {
                        const ui64 meetingInplaced = x.MeetsInplaced ? x.Live.HugeBytes : 0;
                        byRanges += meetingInplaced;
                        if (!x.Overlaps) {
                            continue;
                        } else if (x.Live.InlinableHugeBytes) {
                            byKeys += *x.Live.InlinableHugeBytes;
                        } else {
                            byKeys += meetingInplaced + (x.Live.Inplaced ? x.OverlappedHugeBytes : 0);
                        }
                    }
                    return Min(byRanges, byKeys);
                }
            };

            void SetOutput(TCandidate &c, ui64 keepBytes) const {
                c.OutputChunks = TUtils::EstimateJobOutputChunks(keepBytes, ChunkSize,
                    Params.AppendBlockSize, Params.StripeSstBytes);
                c.StripeBlocksAllocated = TUtils::EstimateOutputStripeBlocks(keepBytes,
                    Params.AppendBlockSize, Params.StripeSstBytes);
            }

            void ScanSameLevel(ui32 levelIdx) {
                const TLevelSliceSnapshot &slice = LevelSnap.SliceSnap;
                const TSortedLevel &sorted = slice.GetLevelXRef(levelIdx);
                ScanRuns(sorted.Segs->Segments, levelIdx + 1, levelIdx + 1);
            }

            // Every contiguous run of up to MaxSsts SSTs of segs, rewritten into targetLevel.
            void ScanRuns(const TSegments &segs, ui32 srcLevel, ui32 targetLevel) {
                const ui32 n = segs.size();
                for (ui32 i = 0; i < n; ++i) {
                    ui32 inputChunks = 0;
                    ui32 stripeBlocks = 0;
                    ui64 keepBytes = 0;
                    TInlinedHuge inlinedHuge;
                    ui64 hugeGarbage = 0;
                    const ui32 maxW = Min(MaxSsts, n - i);
                    for (ui32 w = 1; w <= maxW; ++w) {
                        const auto sst = segs[i + w - 1];
                        inputChunks += TUtils::SstInputChunks(*sst);
                        stripeBlocks += TUtils::SstReleasedStripeBlocks(*sst, Params.AppendBlockSize);
                        keepBytes += TUtils::SstKeepBytes(*sst);
                        if (srcLevel == 0) {
                            // Level 0 SSTs may overlap; the SSTs of a sorted level do not, so no blob of
                            // theirs meets parts of itself in another one
                            inlinedHuge.Add(*sst);
                        }
                        hugeGarbage += TUtils::SstHugeGarbageBytes(*sst);

                        TCandidate c;
                        c.SrcLevel = srcLevel;
                        c.TargetLevel = targetLevel;
                        c.SrcFirst = segs.begin() + i;
                        c.SrcLast = segs.begin() + i + w;
                        c.InputChunks = inputChunks;
                        c.StripeBlocksReleased = stripeBlocks;
                        SetOutput(c, keepBytes + inlinedHuge.Bytes());
                        c.HugeGarbage = hugeGarbage;
                        if (srcLevel == 0) {
                            c.Kind = TCandidate::EKind::Level0;
                        } else {
                            c.Kind = (w == 1) ? TCandidate::EKind::Squeeze : TCandidate::EKind::Pack;
                        }
                        Consider(std::move(c));
                    }
                }
            }

            // A Level 0 SST may hold live records together with references to huge blobs that
            // barriers have already collected. Only a rewrite releases those, and with writes
            // stopped by the lack of space Level 0 does not grow to the rank Balance needs.
            // A run of Level 0 SSTs goes, as in TBalanceLevel0, into an empty partially sorted
            // level. Balance, which drains those levels, is skipped in emergency mode too, so
            // with none of them empty the run goes back to Level 0, as an explicit compaction
            // of Level 0 does. The run need not start at the oldest SST: as for an explicit
            // Level 0 compaction, huge-blob parts are checked against the rest of the index by LSN.
            void ScanLevel0() {
                const ui32 targetLevel = FindEmptyPartiallySortedLevel(LevelSnap.SliceSnap, *Params.Boundaries);
                auto it = LevelSnap.SliceSnap.GetLevel0SstIterator();
                for (it.SeekToFirst(); it.Valid(); it.Next()) {
                    CheckCompactionYield(Yield);
                    Level0Ssts.push_back(it.Get());
                }
                ScanRuns(Level0Ssts, 0, targetLevel);
            }

            std::pair<typename TSegments::const_iterator, typename TSegments::const_iterator>
            FindOverlap(const TSegments &segs, const TKey &firstKey, const TKey &lastKey) const {
                if (segs.empty()) {
                    return {segs.end(), segs.end()};
                }
                auto firstIt = ::LowerBound(segs.begin(), segs.end(), firstKey, TLess());
                if (firstIt != segs.begin()) {
                    --firstIt;
                    if ((*firstIt)->LastKey() < firstKey) {
                        ++firstIt;
                    }
                }
                auto endIt = ::UpperBound(segs.begin(), segs.end(), lastKey, TLess());
                return {firstIt, endIt};
            }

            void ScanCrossLevel(ui32 srcLevelIdx) {
                const TLevelSliceSnapshot &slice = LevelSnap.SliceSnap;
                if (srcLevelIdx + 1 >= slice.GetLevelXNumber()) {
                    return;
                }
                const TSegments &srcSegs = slice.GetLevelXRef(srcLevelIdx).Segs->Segments;
                const TSegments &nextSegs = slice.GetLevelXRef(srcLevelIdx + 1).Segs->Segments;
                if (srcSegs.empty() || nextSegs.empty()) {
                    return;
                }

                const ui32 srcLevel = srcLevelIdx + 1;
                for (auto srcIt = srcSegs.begin(); srcIt != srcSegs.end(); ++srcIt) {
                    auto [nextFirst, nextLast] = FindOverlap(nextSegs,
                        (*srcIt)->FirstKey(), (*srcIt)->LastKey());
                    const ui32 overlap = static_cast<ui32>(nextLast - nextFirst);
                    if (overlap == 0) {
                        continue; // PromoteSsts handles non-intersecting SSTs
                    }
                    if (overlap + 1 > MaxSsts) {
                        continue;
                    }

                    TCandidate c;
                    c.Kind = TCandidate::EKind::CrossLevel;
                    c.SrcLevel = srcLevel;
                    c.TargetLevel = srcLevel + 1;
                    c.SrcFirst = srcIt;
                    c.SrcLast = srcIt + 1;
                    c.NextFirst = nextFirst;
                    c.NextLast = nextLast;
                    ui64 keepBytes = 0;
                    TInlinedHuge inlinedHuge;
                    auto addInput = [&](const TLevelSegment &sst) {
                        CheckCompactionYield(Yield);
                        c.InputChunks += TUtils::SstInputChunks(sst);
                        c.StripeBlocksReleased += TUtils::SstReleasedStripeBlocks(sst, Params.AppendBlockSize);
                        keepBytes += TUtils::SstKeepBytes(sst);
                        c.HugeGarbage += TUtils::SstHugeGarbageBytes(sst);
                        inlinedHuge.Add(sst);
                    };
                    addInput(**srcIt);
                    for (auto it = nextFirst; it != nextLast; ++it) {
                        addInput(**it);
                    }
                    SetOutput(c, keepBytes + inlinedHuge.Bytes());
                    Consider(std::move(c));
                }
            }

            void ApplyBest() {
                auto &compactSsts = Task->CompactSsts;
                if (Best.Kind == TCandidate::EKind::CrossLevel) {
                    compactSsts.TargetLevel = Best.TargetLevel;
                    compactSsts.PushSstFromLevelX(Best.SrcLevel, Best.SrcFirst, Best.SrcLast);
                    compactSsts.LastCompactedKey = (*Best.SrcFirst)->LastKey();
<<<<<<< HEAD
                    compactSsts.PushSstFromLevelX(Best.SrcLevel + 1, Best.NextFirst, Best.NextLast);
=======
                    compactSsts.PushSstFromLevelX(Best.SrcLevel + 1, Best.NextFirst, Best.NextLast, Yield);
                } else if (Best.Kind == TCandidate::EKind::Level0) {
                    // Level 0 SSTs overlap, so each one is a chain of its own, as in TBalanceLevel0.
                    compactSsts.TargetLevel = Best.TargetLevel;
                    for (auto it = Best.SrcFirst; it != Best.SrcLast; ++it) {
                        CheckCompactionYield(Yield);
                        compactSsts.PushOneSst(0, *it);
                    }
>>>>>>> 98a6b36d456 (Let emergency compaction rewrite VDisk Level 0 (#62771))
                } else {
                    TUtils::CompactContiguousSsts(
                        LevelSnap.SliceSnap,
                        Best.SrcLevel,
                        Best.SrcFirst,
                        Best.SrcLast,
                        compactSsts);
                }
            }

            EAction Choose() {
                const TLevelSliceSnapshot &slice = LevelSnap.SliceSnap;
                const ui32 nLevels = slice.GetLevelXNumber();

                // Prefer last populated level first (typical "all data on 17/18" case).
                for (i32 i = static_cast<i32>(nLevels) - 1; i >= 0; --i) {
                    ScanSameLevel(static_cast<ui32>(i));
                }
                for (i32 i = static_cast<i32>(nLevels) - 2; i >= 0; --i) {
                    ScanCrossLevel(static_cast<ui32>(i));
                }
                // Outside emergency mode Balance owns Level 0 and batches it by its rank.
                if (Params.EmergencyMode) {
                    ScanLevel0();
                }

                if (Best.Kind == TCandidate::EKind::None) {
                    return ActNothing;
                }

                if (HullCtx->VCtx->ActorSystem) {
                    YDB_LOG_INFO_CTX_COMP(*HullCtx->VCtx->ActorSystem, NKikimrServices::BS_HULLCOMP,
                        "TStrategyEmergency decided to compact",
                        {"VDiskLogPrefix", HullCtx->VCtx->VDiskLogPrefix},
                        {"candidate", Best.ToString()},
                        {"budget", Params.FreeChunksBudget});
                }
                ApplyBest();
                // The scan already measured this candidate exactly; hand those numbers to
                // the broker rather than letting the generic estimator redo them coarsely.
                Task->Forecast.Valid = true;
                Task->Forecast.OutputChunks = Best.OutputChunks;
                Task->Forecast.InputChunks = Best.InputChunks;
                Task->Forecast.StripeBlocksAllocated = Best.StripeBlocksAllocated;
                Task->Forecast.StripeBlocksReleased = Best.StripeBlocksReleased;
                Task->Forecast.HugeGarbageBytes = Best.HugeGarbage;
                return ActCompactSsts;
            }
        };

    } // NHullComp
} // NKikimr
