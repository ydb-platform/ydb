#pragma once

#include <ydb/core/blobstorage/vdisk/hulldb/hull_ds_all_snap.h>
#include <ydb/core/blobstorage/vdisk/hulldb/generic/blobstorage_hullmergeits.h>

namespace NKikimr {

    ////////////////////////////////////////////////////////////////////////////
    // Handoff map - we build a map of keys to pass to other replicas
    // It does something useful for LogoBlobs only,
    // for other types it does nothing (because we replicate LogoBlobs only)
    ////////////////////////////////////////////////////////////////////////////
    template <class TKey, class TMemRec>
    class THandoffMap : public TThrRefBase {
    public:
        typedef ::NKikimr::TLevelIndexSnapshot<TKey, TMemRec> TLevelIndexSnapshot;

        //////////////// Statistics ////////////////////////////////////////////
        struct TStat {
            // build plan stat
            ui64 ItemsTotal = 0;
            ui64 ItemsMarkedDeleteOnly = 0;
            ui64 SkippedLevelItems = 0;

            // restore/send stat
            ui64 SuccessfulMoveSend = 0;
            ui64 FailedMoveSend = 0;

            TString ToStringBuildPlanStat() const {
                return Sprintf("Total# %" PRIu64 "  MarkedDeleteOnly# %" PRIu64 " SkippedLevelItems# %" PRIu64,
                               ItemsTotal, ItemsMarkedDeleteOnly, SkippedLevelItems);
            }

            TString ToStringRuntimeStat() const {
                return Sprintf("SuccessfulMoveSend# %" PRIu64 " FailedMoveSend# %" PRIu64,
                               SuccessfulMoveSend, FailedMoveSend);
            }
        };

        THandoffMap(const THullCtxPtr &hullCtx,
                bool runHandoff,
                const TActorId &skeletonId)
            : HullCtx(hullCtx)
            , Top(HullCtx->VCtx->Top)
            , RunHandoff(runHandoff)
            , SkeletonId(skeletonId)
        {
        }

        // Prepares a map of commands for every record, whether we need to move some part, delete some part or keep
        // the record unchanged.
        template <class TIterator>
        void BuildMap(const TLevelIndexSnapshot& levelSnap, const TIterator& i);

        // Apply the current key's deletion mask to the record being written.
        void Transform(const TKey& key, TMemRec& memRec, TDataMerger& dataMerger);

        // Advance once per input key, including keys dropped by GC.
        void Next() {
            ++Counter;
        }

        // Rewind for the write pass after planning.
        void RestartTransform() {
            Counter = 0;
        }

    private:
        THullCtxPtr HullCtx;
        const std::shared_ptr<TBlobStorageGroupInfo::TTopology> Top;
        const bool RunHandoff;
        const TActorId SkeletonId;

        std::vector<NMatrix::TVectorType::TRaw> DelMap;
        size_t Counter = 0;
        TStat Stat;
    };

    template <class TKey, class TMemRec>
    inline void THandoffMap<TKey, TMemRec>::Transform(const TKey& key, TMemRec& memRec, TDataMerger& dataMerger) {
        if constexpr (std::is_same_v<TKey, TKeyLogoBlob>) {
            if (!RunHandoff) {
                return;
            }

            Y_VERIFY_S(Counter < DelMap.size(), HullCtx->VCtx->VDiskLogPrefix);
            TIngress ingress = memRec.GetIngress(); // ingress we are going to change
            ui8 vecSize = Top->GType.TotalPartCount();

            const NMatrix::TVectorType delPlan(DelMap[Counter], vecSize);
            const NMatrix::TVectorType delVec = delPlan & ingress.LocalParts(Top->GType);

            if (delVec.Empty()) {
                return;
            }

            // mark deleted handoff parts in ingress
            for (ui8 i : delVec) {
                // this clears local bit too
                ingress.DeleteHandoff(Top.get(), HullCtx->VCtx->ShortSelfVDisk, TLogoBlobID(key.LogoBlobID(), i + 1), true);
            }

            // update merger with the filtered parts (only remaining local parts are kept)
            dataMerger.FilterLocalParts(ingress.LocalParts(Top->GType));

            // reinstate memRec
            memRec = TMemRecLogoBlob(ingress);
            memRec.SetDiskBlob(TDiskPart(0, 0, dataMerger.GetInplacedBlobSize(key.LogoBlobID())));
            memRec.SetType(dataMerger.GetType());

            Y_VERIFY_S(memRec.GetLocalParts(Top->GType) == dataMerger.GetParts(),
                HullCtx->VCtx->VDiskLogPrefix);
        } else {
            // do nothing, we replicate LogoBlobs only
            Y_UNUSED(key, memRec);
            Y_VERIFY_DEBUG_S(dataMerger.Empty(), HullCtx->VCtx->VDiskLogPrefix);
        }
    }

    template <class TKey, class TMemRec>
    template <class TIterator>
    inline void THandoffMap<TKey, TMemRec>::BuildMap(const TLevelIndexSnapshot& levelSnap, const TIterator& i) {
        if constexpr (std::is_same_v<TKey, TKeyLogoBlob>) {
            typedef ::NKikimr::TIndexRecordMerger<TKey, TMemRec> TIndexRecordMerger;
            typedef typename TLevelIndexSnapshot::TForwardIterator TLevelIt;

            if (RunHandoff) {

                auto doMerge = [this](const TKeyLogoBlob& key, const TIndexRecordMerger&, const TIndexRecordMerger& dbMerger) {
                    Stat.ItemsTotal++;
                    const TLogoBlobID& id = key.LogoBlobID();
                    TIngress globalIngress = dbMerger.GetMemRec().GetIngress();
                    auto del = globalIngress.GetVDiskHandoffDeletedVec(Top.get(), HullCtx->VCtx->ShortSelfVDisk, id) & globalIngress.LocalParts(Top->GType);
                    DelMap.push_back(del.Raw());

                    // update stat
                    bool delEmpty = del.Empty();
                    Stat.ItemsMarkedDeleteOnly += unsigned(!delEmpty);
                };

                using namespace std::placeholders;
                auto crash = std::bind(MergeIteratorWithWholeDbDefaultCrashReport<const TIterator &, const TLevelIt &>,
                                       HullCtx->VCtx->VDiskLogPrefix, _1, _2);

                // the subset we processing
                TIterator subsIt(i);
                subsIt.SeekToFirst();
                // for the whole level index
                TLevelIt dbIt(HullCtx, std::addressof(levelSnap)); // addressof instead of "&" fixes ICE for MSVC (CROWDFUNDING-8)

                MergeIteratorWithWholeDb<TIndexRecordMerger>(Top->GType, subsIt, dbIt, doMerge, crash);
            }

            YDB_LOG_INFO_CTX_COMP(*TlsActivationContext, NKikimrServices::BS_HANDOFF, VDISKP(HullCtx->VCtx->VDiskLogPrefix, "THandoffMap: map build: %s", Stat.ToStringBuildPlanStat().data()));
        } else {
            // do nothing, we replicate LogoBlobs only
            Y_UNUSED(levelSnap, i);
        }
    }

    ////////////////////////////////////////////////////////////////////////////
    // CreateHandoffMap
    ////////////////////////////////////////////////////////////////////////////
    template <class TKey, class TMemRec>
    TIntrusivePtr<THandoffMap<TKey, TMemRec>> CreateHandoffMap(
                const THullCtxPtr& hullCtx,
                bool runHandoff,
                const TActorId& skeletonId) {
        return new THandoffMap<TKey, TMemRec>(hullCtx, runHandoff, skeletonId);
    }

} // NKikimr
