#pragma once

#include "defs.h"
#include "blobstorage_hulldefs.h"
#include "hullds_settings.h"

#include <util/generic/yexception.h>

namespace NKikimr {

    class TTestContexts {
    public:
        TTestContexts(
                ui32 chunkSize = 135249920,
                ui64 compWorthReadSize = (2ul << 20ul),
                bool allowKeepFlags = true,
                TDuration storageRatioCalcPeriod = TDuration::Minutes(5),
                TDuration storageRatioMaxCalcDuration = TDuration::Seconds(1))
            : ChunkSize(chunkSize)
            , CompWorthReadSize(compWorthReadSize)
            , GroupInfo(MakeIntrusive<TBlobStorageGroupInfo>(TBlobStorageGroupType::Erasure4Plus2Block, 2u, 4u))
            , VCfg(TVDiskConfig::TBaseInfo::SampleForTests())
            , VCtx(new TVDiskContext(TActorId(), GroupInfo->PickTopology(), new ::NMonitoring::TDynamicCounters(),
                        TVDiskID(), nullptr, NPDisk::DEVICE_TYPE_UNKNOWN))
            , HullCtx(
                    new THullCtx(
                        VCtx,
                        GroupInfo,
                        MakeIntrusive<TVDiskConfig>(VCfg),
                        ChunkSize,
                        CompWorthReadSize,
                        true,
                        true,
                        allowKeepFlags,
                        true,
                        1,      // HullSstSizeInChunksFresh
                        1,      // HullSstSizeInChunksLevel
                        0.5,
                        storageRatioCalcPeriod,
                        storageRatioMaxCalcDuration,
                        8u,
                        8u))
            , LevelIndexSettings(
                HullCtx,
                8u,                         // Level0MaxSstsAtOnce
                64u << 20u,                 // BufSize
                0,                          // CompThreshold
                TDuration::Minutes(10),     // HistoryWindow
                10u,                        // HistoryBuckets
                false,
                false)
        {}

        inline TVDiskContextPtr GetVCtx() {
            return VCtx;
        }

        inline THullCtxPtr GetHullCtx() {
            return HullCtx;
        }

        const TLevelIndexSettings &GetLevelIndexSettings() const {
            return LevelIndexSettings;
        }

        template <class TLevelIndex>
        i64 RetireFresh(TLevelIndex& index) const {
            Y_ENSURE(index.NeedsFreshCompaction(0, true), "Expected a Fresh segment to compact");
            auto segment = index.FindFreshSegmentForCompaction();
            const auto bytes = VCtx->FreshIndex.GetCounter();
            const i64 beforeRetirement = bytes->Val();
            index.FreshCompactionSstCreated(std::move(segment));
            index.FreshCompactionFinished();
            return bytes->Val() - beforeRetirement;
        }

    private:
        const ui32 ChunkSize;
        const ui64 CompWorthReadSize;
        TIntrusivePtr<TBlobStorageGroupInfo> GroupInfo;
        TVDiskConfig VCfg;
        TVDiskContextPtr VCtx;
        THullCtxPtr HullCtx;
        TLevelIndexSettings LevelIndexSettings;
    };

    class TIntContainer : public TVector<int> {
    public:
        TIntContainer(const TVector<int> &src)
            : TVector<int>(src)
        {}

        bool Empty() const {
            return empty();
        }
    };

    struct TVectorIt {
        using TContType = TIntContainer;

        TIntContainer *Vec;
        TIntContainer::iterator It;

        TVectorIt(const THullCtxPtr &hullCtx, TContType *vec)
            : Vec(vec)
            , It()
        {
            Y_UNUSED(hullCtx);
        }

        TVectorIt() = default;

        bool Valid() const {
            return Vec && It >= Vec->begin() && It < Vec->end();
        }

        void Next() {
            Y_DEBUG_ABORT_UNLESS(Valid());
            ++It;
        }

        void SetNoBlob() {
        }

        template<typename TKey>
        void Merge(const TVectorIt, TKey) {
        }

        TMemPart GetMemData() const{
            return TMemPart(0, 0);
        }

        int GetType() const{
            return 0;
        }

        bool HasData() const{
            return Valid();
        }

        void Prev() {
            if (It == Vec->begin())
                It = {};
            else
                --It;
        }

        int GetCurKey() const {
            Y_DEBUG_ABORT_UNLESS(Valid());
            return *It;
        }

        void SeekToFirst() {
            It = Vec->begin();
        }

        void Seek(int key) {
            It = ::LowerBound(Vec->begin(), Vec->end(), key);
        }

        TString ToString() const {
            Y_DEBUG_ABORT_UNLESS(Valid());
            return Sprintf("%d", *It);
        }

    };

} // NKikimr
