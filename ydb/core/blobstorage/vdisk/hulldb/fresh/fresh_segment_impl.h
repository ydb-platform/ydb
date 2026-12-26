#pragma once

#include "defs.h"
#include "fresh_packed_index.h"
#include "fresh_segment.h"

#include <ydb/core/base/appdata_fwd.h>
#include <ydb/core/blobstorage/base/utility.h>
#include <ydb/core/blobstorage/vdisk/hulldb/base/hullbase_logoblob.h>
#include <ydb/core/blobstorage/vdisk/hulldb/base/blobstorage_blob.h>
#include <ydb/core/util/btree.h>
#include <library/cpp/threading/skip_list/skiplist.h>
#include <library/cpp/monlib/service/pages/templates.h>
#include <util/generic/intrlist.h>
#include <util/generic/set.h>
#include <util/system/align.h>
#include <util/system/mutex.h>

#include <new>
#include <utility>
#include <variant>


namespace NKikimr {
    namespace NFreshSegment {

        // Packing runs in a single batch-pool activation and visits each node at most twice.
        constexpr size_t MaxIndexPackingNodes = 10'000;

        class TIndexPackingReservation : TNonCopyable {
        public:
            explicit TIndexPackingReservation(size_t bytes);
            TIndexPackingReservation(TIndexPackingReservation&& other) noexcept;
            ~TIndexPackingReservation();

            explicit operator bool() const {
                return Bytes != 0;
            }

            static size_t GetAvailableBytes();

        private:
            size_t Bytes = 0;
        };

        /////////////////////////////////////////////////////////////////////////////////////////
        // NFreshSegment::TIdxKey
        /////////////////////////////////////////////////////////////////////////////////////////
        template <class TKey, class TMemRec>
        struct TIdxKey {
            ui64 Lsn;
            TKey Key;
            TMemRec MemRec;

            TIdxKey()
                : Lsn(0)
                , Key()
                , MemRec()
            {}

            TIdxKey(ui64 lsn, const TKey &key, const TMemRec &memRec)
                : Lsn(lsn)
                , Key(key)
                , MemRec(memRec)
            {}

            TIdxKey(const TIdxKey &x)
                : Lsn(x.Lsn)
                , Key(x.Key)
                , MemRec(x.MemRec)
            {}

            struct TLess {
                i64 operator () (const auto& x, const auto& y) const {
                    if (x.Key < y.Key)
                        return -1;
                    else if (y.Key < x.Key)
                        return 1;
                    else {
                        i64 res = (x.Lsn < y.Lsn) ? -1 : ((y.Lsn < x.Lsn) ? 1 : 0);
                        return res;
                    }
                }
            };

            TString ToString() const {
                TStringStream str;
                str << "[Key# " << Key.ToString() << " Lsn# " << Lsn << "]";
                return str.Str();
            }

            void DebugPrint(IOutputStream &str) const {
                str << "key=" << Key.ToString() << " lsn=" << Lsn;
            }
        };

    } // NFreshSegment
} // NKikimr


template <class TKey, class TMemRec>
struct TPodTraits<::NKikimr::NFreshSegment::TIdxKey<TKey, TMemRec>> {
    enum {
        IsPod = TTypeTraits<TKey>::IsPod && TTypeTraits<TMemRec>::IsPod
    };
};


namespace NKikimr {

    /////////////////////////////////////////////////////////////////////////////////////////
    // TFreshIndex
    /////////////////////////////////////////////////////////////////////////////////////////
    template <class TKey, class TMemRec>
    class TFreshIndex : public TAtomicRefCountWithDeleterInBatchPool<TFreshIndex<TKey, TMemRec>> {
        using TBase = TAtomicRefCountWithDeleterInBatchPool<TFreshIndex<TKey, TMemRec>>;

    public:
        using TIdxKey = NFreshSegment::TIdxKey<TKey, TMemRec>;
        using TSkipList = NThreading::TSkipList<TIdxKey, typename TIdxKey::TLess, TTransparentMemoryPool>;

        class TIterator;

    private:
        static constexpr bool SupportsBTree = std::is_same_v<TKey, TKeyLogoBlob>;
        static constexpr size_t BTreePageSize = 1024;

        struct TBTreeKey {
            TKey Key;
            ui64 Lsn;

            bool operator<(const TBTreeKey& other) const {
                return typename TIdxKey::TLess{}(*this, other) < 0;
            }
        };

        struct TStreamSplitPolicy {
            static constexpr size_t SpareSlots = 2;

            static bool SameStream(const TBTreeKey& a, const TBTreeKey& b) {
                const TLogoBlobID x = a.Key.LogoBlobID();
                const TLogoBlobID y = b.Key.LogoBlobID();
                return x.TabletID() == y.TabletID() && x.Channel() == y.Channel();
            }
        };

        using TBTreeIndex = TBTree<TBTreeKey, TMemRec, TLess<TBTreeKey>, TTransparentMemoryPool, BTreePageSize,
            std::conditional_t<SupportsBTree, TStreamSplitPolicy, void>>;
        using TBackend = std::conditional_t<SupportsBTree, std::variant<TSkipList, TBTreeIndex>, std::variant<TSkipList>>;

        static TBackend MakeBackend(TTransparentMemoryPool& arena, bool enableBTree) {
            if constexpr (SupportsBTree) {
                if (enableBTree) {
                    return TBackend(std::in_place_type<TBTreeIndex>, arena);
                }
            }
            return TBackend(std::in_place_type<TSkipList>, arena);
        }

    public:
        using TSafeAccess = std::conditional_t<SupportsBTree, typename TBTreeIndex::TSafeAccess, std::monostate>;

        TFreshIndex(TVDiskContextPtr vctx, bool enableBTree = false)
            : TBase(TDeleteInBatchPool(vctx->ActorSystem))
            , LocalArena(TMemoryConsumer(vctx->FreshIndex), (8 << 20), TMemoryPool::TLinearGrow::Instance())
            , Idx(MakeBackend(LocalArena, enableBTree))
        {}

        bool Insert(const TIdxKey &key) {
            if constexpr (SupportsBTree) {
                if (auto* tree = std::get_if<TBTreeIndex>(&Idx)) {
                    return tree->Emplace(TBTreeKey{key.Key, key.Lsn}, key.MemRec);
                }
            }
            return std::get<TSkipList>(Idx).Insert(key);
        }

        size_t GetSize() const {
            if constexpr (SupportsBTree) {
                if (const auto* tree = std::get_if<TBTreeIndex>(&Idx)) {
                    return tree->Size();
                }
            }
            return std::get<TSkipList>(Idx).GetSize();
        }

        bool IsBTree() const {
            if constexpr (SupportsBTree) {
                return std::holds_alternative<TBTreeIndex>(Idx);
            }
            return false;
        }

        const char* GetBackendName() const {
            return IsBTree() ? "B+ tree" : "SkipList";
        }

        // Acquire while serialized with writes. The caller must keep this index alive while reading.
        TSafeAccess SafeAccess() const {
            if constexpr (SupportsBTree) {
                if (const auto* tree = std::get_if<TBTreeIndex>(&Idx)) {
                    return tree->SafeAccess();
                }
            }
            return {};
        }

        size_t GetPageRequests() const requires (SupportsBTree) {
            const auto* tree = std::get_if<TBTreeIndex>(&Idx);
            return tree ? tree->GetPageRequests() : 0;
        }

        size_t GetLeafRecordsCopied() const requires (SupportsBTree) {
            const auto* tree = std::get_if<TBTreeIndex>(&Idx);
            return tree ? tree->GetLeafRecordsCopied() : 0;
        }

        size_t GetLeafCopies() const requires (SupportsBTree) {
            const auto* tree = std::get_if<TBTreeIndex>(&Idx);
            return tree ? tree->GetLeafCopies() : 0;
        }

        size_t GetAllocatorBytes() const {
            return LocalArena.GetBackingBytes();
        }

        void HoldPackingReservation(NFreshSegment::TIndexPackingReservation&& reservation) {
            PackingReservation.emplace(std::move(reservation));
        }

    private:
        // Return the overlap reservation after the original index arena is freed.
        std::optional<NFreshSegment::TIndexPackingReservation> PackingReservation;
        TTransparentMemoryPool LocalArena;
        TBackend Idx;
    };


    /////////////////////////////////////////////////////////////////////////////////////////
    // TFreshIndex::TIterator
    /////////////////////////////////////////////////////////////////////////////////////////
    template <class TKey, class TMemRec>
    class TFreshIndex<TKey, TMemRec>::TIterator {
        struct TSkipListCursor {
            const TSkipList* Index = nullptr;
            typename TSkipList::TIterator It;

            bool Valid() const { return It.IsValid(); }
            void Next() { It.Next(); }
            void Prev() { It.Prev(); }
            void SeekToFirst() {
                if (Index) {
                    It = Index->SeekToFirst();
                }
            }
            void SeekToLast() {
                if (Index) {
                    It = Index->SeekToLast();
                }
            }
            void Seek(const TKey& key) {
                if (Index) {
                    It = Index->SeekTo(TIdxKey(0, key, TMemRec()));
                }
            }
            const TKey& GetKey() const { return It.GetValue().Key; }
            const TMemRec& GetMemRec() const { return It.GetValue().MemRec; }
            ui64 GetLsn() const { return It.GetValue().Lsn; }
        };

        struct TBTreeCursor {
            typename TBTreeIndex::TSafeIterator It;

            bool Valid() const { return It.IsValid(); }
            void Next() { It.Next(); }
            void Prev() { It.Prev(); }
            void SeekToFirst() { It.SeekFirst(); }
            void SeekToLast() { It.SeekLast(); }
            void Seek(const TKey& key) { It.SeekLowerBound(TBTreeKey{key, 0}); }
            const TKey& GetKey() const { return It.GetKey().Key; }
            const TMemRec& GetMemRec() const { return It.GetValue(); }
            ui64 GetLsn() const { return It.GetKey().Lsn; }
        };

    public:
        template <class... TOthers>
        using TCursors = std::conditional_t<SupportsBTree, std::variant<TSkipListCursor, TBTreeCursor, TOthers...>,
            std::variant<TSkipListCursor, TOthers...>>;

        template <class TResult = TCursors<>>
        static TResult MakeCursor(const TFreshIndex* index, const TSafeAccess& access) {
            if constexpr (SupportsBTree) {
                if (index && index->IsBTree()) {
                    return TBTreeCursor{access.Iterator()};
                }
            }
            return TSkipListCursor{index ? &std::get<TSkipList>(index->Idx) : nullptr, {}};
        }

        TIterator() = default;

        // Used for direct scans by the writer or after the writer is gone.
        explicit TIterator(const TFreshIndex* index)
            : TIterator(index, index ? index->SafeAccess() : TSafeAccess{})
        {}

        TIterator(const TFreshIndex* index, const TSafeAccess& access)
            : Cursor(MakeCursor(index, access))
        {}

        template <class TCallback>
        void Visit(TCallback&& callback) {
            std::visit(std::forward<TCallback>(callback), Cursor);
        }

    private:
        TCursors<> Cursor;
    };

    template <class TMemRec>
    void ClearFreshRopeAddress(TMemRec& memRec) {
        if constexpr (std::is_same_v<TMemRec, TMemRecLogoBlob>) {
            if (memRec.GetType() == TBlobType::MemBlob) {
                memRec.SetMemBlob(0, memRec.DataSize());
            }
        }
    }

    template <class TKey, class TMemRec>
    class TFreshIndexHandle {
    public:
        using TMutableIndex = TFreshIndex<TKey, TMemRec>;
        using TPackedIndex = TFreshPackedIndex<TKey, TMemRec>;
        using TIndex = std::variant<TIntrusiveConstPtr<TMutableIndex>, std::shared_ptr<const TPackedIndex>>;

        struct TCutoff : TIntrusiveListItem<TCutoff> {
            explicit TCutoff(ui64 lsn)
                : Lsn(lsn)
            {}

            const ui64 Lsn;
        };

        explicit TFreshIndexHandle(TIntrusiveConstPtr<TMutableIndex> index)
            : Index(std::move(index))
        {}

        void Register(TCutoff& cutoff) {
            with_lock (Mutex) {
                // Snapshot capture follows the writer's nondecreasing LSN.
                Y_DEBUG_ABORT_UNLESS(Cutoffs.Empty() || Cutoffs.Back()->Lsn <= cutoff.Lsn);
                Cutoffs.PushBack(&cutoff);
            }
        }

        void Unregister(TCutoff& cutoff) {
            with_lock (Mutex) {
                cutoff.Unlink();
            }
        }

        TIndex Pin() {
            with_lock (Mutex) {
                return Index;
            }
        }

        // The last writer/data owner calls this after releasing the ropes. All
        // remaining registrations belong to index readers, and can only disappear.
        void Pack(TMutableIndex& index, ui64 lastLsn, TMemoryConsumer consumer) {
            const size_t nodes = index.GetSize();
            if (nodes > NFreshSegment::MaxIndexPackingNodes) {
                return;
            }
            ui64 cutoff;
            with_lock (Mutex) {
                if (Cutoffs.Empty()) {
                    return;
                }
                cutoff = Cutoffs.Back()->Lsn;
            }

            const size_t available = NFreshSegment::TIndexPackingReservation::GetAvailableBytes();
            if (!available || (cutoff == lastLsn && TPackedIndex::GetPackedBytes(nodes, 0) > available)) {
                return;
            }

            typename TMutableIndex::TIterator cursor(&index);
            cursor.Visit([&](auto& it) { PackRecords(index, it, cutoff, available, consumer); });
        }

    private:
        void PackRecords(TMutableIndex& index, auto& it, ui64 cutoff, size_t available,
                const TMemoryConsumer& consumer) {
            // Count first to allocate the final arrays directly and stop if they cannot fit.
            size_t records = 0;
            size_t highKeys = 0;
            std::optional<NLogoBlobIndex::TLogoBlobIdHigh> previous;
            for (it.SeekToFirst(); it.Valid(); it.Next()) {
                if (it.GetLsn() > cutoff) {
                    continue;
                }
                ++records;
                if constexpr (std::is_same_v<TKey, TKeyLogoBlob>) {
                    const NLogoBlobIndex::TLogoBlobIdHigh high(it.GetKey().LogoBlobID());
                    if (NLogoBlobIndex::StartsHighRun(high, previous)) {
                        ++highKeys;
                        previous = high;
                    }
                }
                if (TPackedIndex::GetPackedBytes(records, highKeys) > available) {
                    return;
                }
            }
            with_lock (Mutex) {
                if (Cutoffs.Empty()) {
                    return;
                }
            }
            NFreshSegment::TIndexPackingReservation reservation(TPackedIndex::GetPackedBytes(records, highKeys));
            if (!reservation) {
                return;
            }
            std::shared_ptr<TPackedIndex> packed;
            try {
                packed = std::make_shared<TPackedIndex>(consumer, records, highKeys);
            } catch (const std::bad_alloc&) {
                return;
            }
            for (it.SeekToFirst(); it.Valid(); it.Next()) {
                if (it.GetLsn() <= cutoff) {
                    TMemRec memRec = it.GetMemRec();
                    ClearFreshRopeAddress(memRec);
                    packed->Put(it.GetKey(), memRec, it.GetLsn());
                }
            }

            index.HoldPackingReservation(std::move(reservation));
            with_lock (Mutex) {
                Index = std::move(packed);
            }
        }

        TMutex Mutex;
        TIntrusiveList<TCutoff> Cutoffs;
        TIndex Index;
    };

    template <class TKey, class TMemRec>
    class TFreshIndexSnapshot : TNonCopyable {
        using THandle = TFreshIndexHandle<TKey, TMemRec>;
        using TMutableIndex = typename THandle::TMutableIndex;

    public:
        TFreshIndexSnapshot(const TMutableIndex& index, std::shared_ptr<THandle> handle, ui64 lsn)
            : Handle(std::move(handle))
            , Cutoff(lsn)
            , Access(index.SafeAccess())
        {
            if (Handle) {
                Handle->Register(Cutoff);
            }
        }

        ~TFreshIndexSnapshot() {
            if (Handle) {
                Handle->Unregister(Cutoff);
            }
        }

        typename THandle::TIndex Pin() const {
            return Handle ? Handle->Pin() : typename THandle::TIndex{};
        }

        const typename TMutableIndex::TSafeAccess& GetAccess() const {
            return Access;
        }

    private:
        std::shared_ptr<THandle> Handle;
        typename THandle::TCutoff Cutoff;
        typename TMutableIndex::TSafeAccess Access;
    };

    template <class TKey, class TMemRec>
    TFreshIndexAndDataSnapshot<TKey, TMemRec>::TFreshIndexAndDataSnapshot(
            const TIntrusivePtr<TFreshIndexAndData>& indexAndData, EFreshSnapshot mode) {
        if (!indexAndData->Empty()) {
            SnapLsn = indexAndData->GetLastLsn();
            if (mode == EFreshSnapshot::Index) {
                auto& handle = indexAndData->IndexHandle;
                if (!handle) {
                    handle = std::make_shared<TFreshIndexHandle<TKey, TMemRec>>(indexAndData->Index);
                }
                IndexSnapshot = std::make_shared<TFreshIndexSnapshot<TKey, TMemRec>>(*indexAndData->Index,
                    handle, SnapLsn);
            } else {
                IndexAndData = indexAndData;
                if (indexAndData->Index->IsBTree()) {
                    IndexSnapshot = std::make_shared<TFreshIndexSnapshot<TKey, TMemRec>>(*indexAndData->Index,
                        nullptr, SnapLsn);
                }
            }
        }
    }




    /////////////////////////////////////////////////////////////////////////////////////////
    // TFreshIndexAndData implementation
    /////////////////////////////////////////////////////////////////////////////////////////
    template <class TKey, class TMemRec>
    TFreshIndexAndData<TKey, TMemRec>::TFreshIndexAndData(
            THullCtxPtr hullCtx,
            std::shared_ptr<TRopeArena> arena)
        : TBase(TDeleteInBatchPool(hullCtx->VCtx->ActorSystem))
        , HullCtx(hullCtx)
        , Index(MakeIntrusive<TFreshIndex>(hullCtx->VCtx, hullCtx->VCfg->UseFreshLogoBlobBTree))
        , RopeData(std::in_place, hullCtx->VCtx, std::move(arena))
    {}

    template <class TKey, class TMemRec>
    TFreshIndexAndData<TKey, TMemRec>::~TFreshIndexAndData() {
        if (IndexHandle) {
            RopeData.reset();
            IndexHandle->Pack(*Index, LastLsn, TMemoryConsumer(HullCtx->VCtx->FreshIndex));
        }
    }

    template <class TKey, class TMemRec>
    void TFreshIndexAndData<TKey, TMemRec>::PutPrepared(ui64 lsn, const TKey &key, const TMemRec &memRec) {
        typename TFreshIndex::TIdxKey idxKey(lsn, key, memRec);
        Index->Insert(idxKey); // every key is unique, thanks to lsn

        Inserts++;
        Y_DEBUG_ABORT_UNLESS(lsn != ui64(-1) && (LastLsn <= lsn || LastLsn == 0));
        if (FirstLsn == ui64(-1)) {
            FirstLsn = lsn;
        }
        LastLsn = lsn;
    }

    template <typename TKey, typename TMemRec>
    inline void TFreshIndexAndData<TKey, TMemRec>::PutLogoBlobWithData(ui64 /*lsn*/, const TKey& /*key*/, ui8 /*partId*/,
            const TIngress& /*ingress*/, TRope /*buffer*/, std::optional<ui64> /*checksum*/) {
        static_assert(!std::is_same_v<TKey, TKeyLogoBlob>, "not implemented");
    }

    template <>
    inline void TFreshIndexAndData<TKeyLogoBlob, TMemRecLogoBlob>::PutLogoBlobWithData(ui64 lsn,
            const TKeyLogoBlob &key, ui8 partId, const TIngress &ingress, TRope buffer,
            std::optional<ui64> checksum) {
        TMemRecLogoBlob memRec(ingress);
        const EBlobHeaderMode blobHeaderMode = HullCtx->VCfg->BlobHeaderMode;
        const ui64 fullDataSize = key.LogoBlobID().BlobSize();
        const ui8 totalPartCount = HullCtx->VCtx->Top->GType.TotalPartCount();
        const size_t delta = buffer.size();
        const size_t newBlobSize = delta + TDiskBlob::GetBlobHeaderSize(blobHeaderMode);
        constexpr size_t worstRatioPer1k = 128;
        auto& data = *RopeData;
        TRope blob;
        if (newBlobSize <= TDiskBlob::MaxContiguousBlobSize ||
                (newBlobSize <= TDiskBlob::MaxContiguousCopiedBlobSize && buffer.IsSpaceWasted(worstRatioPer1k))) {
            // the data is copied together with the header
            blob = TDiskBlob::CreateContiguous(fullDataSize, partId, totalPartCount, std::move(buffer), *data.Arena,
                blobHeaderMode, checksum);
        } else {
            buffer = TRope::CopySpaceOptimized(std::move(buffer), worstRatioPer1k, *data.Arena);
            blob = TDiskBlob::Create(fullDataSize, partId, totalPartCount, std::move(buffer), *data.Arena, blobHeaderMode,
                checksum);
        }
        data.MemConsumer.Add(delta);
        const ui32 blobSize = blob.GetSize();

        // create additional extent if existing one has exhausted
        if (data.LastExtentSize == TRopeData::ExtentSize) {
            data.Extents.emplace_back();
            data.LastExtentSize = 0;
        }

        // get the last extent and put the rope to its end
        Y_VERIFY_S(data.Extents, HullCtx->VCtx->VDiskLogPrefix);
        auto& extent = data.Extents.back();
        TRope& rope = extent[data.LastExtentSize++];
        rope = std::move(blob);

        // calculate buffer id from the rope address; the address is immutable during fresh segment lifetime, so we can
        // use it directly
        uintptr_t bufferId = reinterpret_cast<uintptr_t>(&rope);
        Y_VERIFY_S((bufferId & 0x7) == 0, HullCtx->VCtx->VDiskLogPrefix);
        bufferId >>= 3;
        Y_VERIFY_S(bufferId <= TMemRecLogoBlob::MaxMemBlobId, HullCtx->VCtx->VDiskLogPrefix);
        memRec.SetMemBlob(bufferId, blobSize);

        Put(lsn, key, memRec);
    }

    template <>
    inline const TRope& TFreshIndexAndData<TKeyLogoBlob, TMemRecLogoBlob>::GetLogoBlobData(const TMemPart& memPart) const {
        const TRope& rope = *reinterpret_cast<const TRope*>(memPart.BufferId << 3);
        Y_VERIFY_S(rope.GetSize() == memPart.Size, HullCtx->VCtx->VDiskLogPrefix);
        return rope;
    }

    template <class TKey, class TMemRec>
    inline const TRope& TFreshIndexAndData<TKey, TMemRec>::GetLogoBlobData(const TMemPart& /*memPart*/) const {
        Y_ABORT("invalid call");
    }

    template <class TKey, class TMemRec>
    void TFreshIndexAndData<TKey, TMemRec>::Put(ui64 lsn, const TKey &key, const TMemRec &memRec) {
        auto type = memRec.GetType();
        auto dataSize = memRec.DataSize();
        switch (type) {
            case TBlobType::MemBlob:
                Y_VERIFY_S(dataSize, HullCtx->VCtx->VDiskLogPrefix);
                MemDataSize += AlignUp(dataSize, 8u);
                OutputEstimate.AddInline(dataSize);
                break;
            case TBlobType::DiskBlob:
                Y_VERIFY_S(!memRec.HasData(), HullCtx->VCtx->VDiskLogPrefix);
                OutputEstimate.AddIndexOnly();
                break;
            case TBlobType::HugeBlob:
                Y_VERIFY_S(memRec.HasData(), HullCtx->VCtx->VDiskLogPrefix);
                HugeDataSize += memRec.DataSize();
                OutputEstimate.AddHuge();
                break;
            default:
                Y_ABORT("Unexpected type: type# %d", int(type));
        }
        PutPrepared(lsn, key, memRec);
    }

    template <class TKey, class TMemRec>
    template <class TCallback>
    void TFreshIndexAndData<TKey, TMemRec>::ForEachHugeBlob(TCallback&& callback) const {
        using TIterator = typename TFreshIndex::TIterator;
        TIterator(Index.get()).Visit([&](auto& it) {
            for (it.SeekToFirst(); it.Valid(); it.Next()) {
                const TMemRec& memRec = it.GetMemRec();
                // Put() rejects ManyHugeBlobs, so a fresh huge record contains a single part.
                if (memRec.GetType() == TBlobType::HugeBlob) {
                    TDiskDataExtractor extr;
                    const TDiskPart& part = memRec.GetDiskData(&extr, nullptr)->SwearOne();
                    if (part.Size) {
                        Y_VERIFY_S(part.ChunkIdx, HullCtx->VCtx->VDiskLogPrefix);
                        callback(part);
                    }
                }
            }
        });
    }

    template <class TKey, class TMemRec>
    void TFreshIndexAndData<TKey, TMemRec>::GetOwnedChunks(TSet<TChunkIdx>& chunks) const {
        ForEachHugeBlob([&chunks](const TDiskPart& part) { chunks.insert(part.ChunkIdx); });
    }

    template <class TKey, class TMemRec>
    void TFreshIndexAndData<TKey, TMemRec>::GetHugeBlobs(TSet<TDiskPart> &hugeBlobs) const {
        using TIterator = typename TFreshIndex::TIterator;
        TIterator(Index.get()).Visit([&](auto& it) {
            for (it.SeekToFirst(); it.Valid(); it.Next()) {
                const TMemRec& memRec = it.GetMemRec();
                if (memRec.GetType() == TBlobType::HugeBlob) {
                    TDiskDataExtractor extr;
                    const TDiskPart& part = memRec.GetDiskData(&extr, nullptr)->SwearOne();
                    bool inserted = hugeBlobs.insert(part).second;
                    Y_VERIFY_S(inserted, HullCtx->VCtx->VDiskLogPrefix);
                }
            }
        });
    }

    /////////////////////////////////////////////////////////////////////////////////////////
    // TFreshIndexAndDataSnapshot iterators
    /////////////////////////////////////////////////////////////////////////////////////////
    template <class TKey, class TMemRec>
    class TFreshIndexAndDataSnapshot<TKey, TMemRec>::TBaseIterator {
        using THandle = TFreshIndexHandle<TKey, TMemRec>;
        using TMutableIndex = typename THandle::TMutableIndex;
        using TPackedIndex = typename THandle::TPackedIndex;
        using TIndex = typename THandle::TIndex;

    protected:
        using TMutableIterator = typename TMutableIndex::TIterator;
        using TIterator = typename TMutableIterator::template TCursors<typename TPackedIndex::TIterator>;

        explicit TBaseIterator(const TFreshIndexAndDataSnapshot* snapshot)
            : Data(snapshot ? snapshot->IndexAndData : nullptr)
            , PinnedIndex(snapshot && snapshot->IndexSnapshot ? snapshot->IndexSnapshot->Pin() : TIndex())
            , Lsn(snapshot ? snapshot->SnapLsn : 0)
            , It(MakeIterator(snapshot, PinnedIndex))
        {}

        static bool Valid(const TIterator& it) {
            return std::visit([](const auto& cursor) { return cursor.Valid(); }, it);
        }

        static TKey GetKey(const TIterator& it) {
            return std::visit([](const auto& cursor) -> TKey { return cursor.GetKey(); }, it);
        }

    private:
        // Data readers borrow the mutable index from Data. Index readers pin their representation separately.
        TIntrusivePtr<TFreshIndexAndData> Data;
        TIndex PinnedIndex;

        static TIterator MakeIterator(const TFreshIndexAndDataSnapshot* snapshot, const TIndex& pinnedIndex) {
            const typename TMutableIndex::TSafeAccess emptyAccess{};
            const auto& access = snapshot && snapshot->IndexSnapshot ? snapshot->IndexSnapshot->GetAccess() : emptyAccess;
            if (snapshot && snapshot->IndexAndData) {
                return TMutableIterator::template MakeCursor<TIterator>(snapshot->IndexAndData->Index.get(), access);
            }
            return std::visit([&](const auto& index) -> TIterator {
                if constexpr (std::is_same_v<std::decay_t<decltype(index)>, TIntrusiveConstPtr<TMutableIndex>>) {
                    return TMutableIterator::template MakeCursor<TIterator>(index.get(), access);
                } else {
                    return typename TPackedIndex::TIterator(index.get());
                }
            }, pinnedIndex);
        }

        TMemRec ReadMemRec(const auto& cursor) const {
            TMemRec memRec = cursor.GetMemRec();
            if constexpr (!std::is_same_v<std::decay_t<decltype(cursor)>, typename TPackedIndex::TIterator>) {
                if (!Data) {
                    ClearFreshRopeAddress(memRec);
                }
            }
            return memRec;
        }

    protected:
        ui64 Lsn;
        TIterator It;

    public:
        using TContType = TFreshIndexAndDataSnapshot;

        bool Valid() const {
            return Valid(It);
        }

        TKey GetCurKey() const {
            return GetKey(It);
        }

        TMemRec GetUnmergedMemRec() const {
            return std::visit([&](const auto& cursor) { return ReadMemRec(cursor); }, It);
        }

    protected:
        template <class TRecordMerger>
        void MergeVersions(auto& cursor, TRecordMerger* merger) const {
            Y_DEBUG_ABORT_UNLESS(cursor.Valid() && cursor.GetLsn() <= Lsn);
            const TKey key = cursor.GetKey();
            do {
                const TMemRec memRec = ReadMemRec(cursor);
                const TRope* rope = nullptr;
                if constexpr (std::is_same_v<TMemRec, TMemRecLogoBlob>) {
                    if (memRec.GetType() == TBlobType::MemBlob && merger->HaveToMergeData()) {
                        Y_ABORT_UNLESS(Data);
                        rope = &Data->GetLogoBlobData(memRec.GetMemData());
                    }
                }
                merger->AddFromFresh(memRec, rope, key, cursor.GetLsn());
                cursor.Next();
            } while (cursor.Valid() && cursor.GetLsn() <= Lsn && cursor.GetKey() == key);
        }

    public:
        void FillInChunkIds(TVector<ui32>&) const {
            // Fresh doesn't have SST chunks.
        }

        void DumpAll(IOutputStream& str) const {
            str << "=== Fresh (lsn=" << Lsn << ")===\n";
            std::visit([&](auto cursor) {
                for (cursor.SeekToFirst(); cursor.Valid(); cursor.Next()) {
                    if (cursor.GetLsn() <= Lsn) {
                        str << cursor.GetKey().ToString() << " " << cursor.GetLsn() << "\n";
                    }
                }
            }, It);
        }
    };

    template <class TKey, class TMemRec>
    class TFreshIndexAndDataSnapshot<TKey, TMemRec>::TForwardIterator
        : public TFreshIndexAndDataSnapshot<TKey, TMemRec>::TBaseIterator
    {
        using TBase = typename TFreshIndexAndDataSnapshot::TBaseIterator;
        using TIterator = typename TBase::TIterator;
        using TBase::It;
        using TBase::Lsn;

        struct TSeekCache {
            TKey SearchedKey;
            TIterator FoundIt;
        };
        std::optional<TSeekCache> SeekCache;

        void SkipInvisible(auto& cursor) const {
            while (cursor.Valid() && Lsn < cursor.GetLsn()) {
                cursor.Next();
            }
        }

    public:
        TForwardIterator(const THullCtxPtr&, const TFreshIndexAndDataSnapshot* snapshot)
            : TBase(snapshot)
        {}

        // A hit leaves the raw cursor on the first unmerged record, even when it is invisible.
        template <class TRecordMerger>
        bool PutExactToMerger(const TKey& key, TRecordMerger* merger) {
            return std::visit([&](auto& cursor) {
                cursor.Seek(key);
                // The first version has the lowest LSN. A newer first version hides the whole key.
                if (!cursor.Valid() || cursor.GetKey() != key || cursor.GetLsn() > Lsn) {
                    return false;
                }
                this->MergeVersions(cursor, merger);
                return true;
            }, It);
        }

        template <bool Forward = true, class TRecordMerger>
        void PutToMergerAndAdvance(TRecordMerger* merger) {
            static_assert(Forward);
            std::visit([&](auto& cursor) {
                this->MergeVersions(cursor, merger);
                SkipInvisible(cursor);
            }, It);
        }

        void Next() {
            std::visit([&](auto& cursor) {
                Y_DEBUG_ABORT_UNLESS(cursor.Valid());
                const TKey key = cursor.GetKey();
                do {
                    cursor.Next();
                } while (cursor.Valid() && cursor.GetKey() == key);
                SkipInvisible(cursor);
            }, It);
        }

        void SeekToFirst() {
            std::visit([&](auto& cursor) {
                cursor.SeekToFirst();
                SkipInvisible(cursor);
            }, It);
        }

        void Seek(const TKey& key) {
            if (SeekCache && SeekCache->SearchedKey <= key &&
                    (!TBase::Valid(SeekCache->FoundIt) || key <= TBase::GetKey(SeekCache->FoundIt))) {
                It = SeekCache->FoundIt;
                return;
            }
            std::visit([&](auto& cursor) {
                cursor.Seek(key);
                SkipInvisible(cursor);
            }, It);
            SeekCache.emplace(TSeekCache{key, It});
        }
    };

    template <class TKey, class TMemRec>
    class TFreshIndexAndDataSnapshot<TKey, TMemRec>::TBackwardIterator
        : public TFreshIndexAndDataSnapshot<TKey, TMemRec>::TBaseIterator
    {
        using TBase = typename TFreshIndexAndDataSnapshot::TBaseIterator;
        using TBase::It;
        using TBase::Lsn;

        void Adjust(auto& cursor) const {
            while (cursor.Valid() && Lsn < cursor.GetLsn()) {
                cursor.Prev();
            }
            // Mergers consume a key's visible versions in ascending LSN order.
            if (cursor.Valid()) {
                const TKey key = cursor.GetKey();
                auto previous = cursor;
                for (previous.Prev(); previous.Valid() && previous.GetKey() == key; previous.Prev()) {
                    cursor = previous;
                }
            }
        }

    public:
        TBackwardIterator(const THullCtxPtr&, const TFreshIndexAndDataSnapshot* snapshot)
            : TBase(snapshot)
        {}

        template <bool Forward = false, class TRecordMerger>
        void PutToMergerAndAdvance(TRecordMerger* merger) {
            static_assert(!Forward);
            // Yield versions in increasing LSN order even when keys are traversed backwards.
            std::visit([&](auto cursor) { this->MergeVersions(cursor, merger); }, It);
            Prev();
        }

        void Prev() {
            std::visit([&](auto& cursor) {
                Y_DEBUG_ABORT_UNLESS(cursor.Valid());
                cursor.Prev();
                Adjust(cursor);
            }, It);
        }

        void SeekToLast() {
            std::visit([&](auto& cursor) {
                cursor.SeekToLast();
                Adjust(cursor);
            }, It);
        }

        void SeekForPrev(const TKey& key) {
            std::visit([&](auto& cursor) {
                cursor.Seek(key);
                if (!cursor.Valid()) {
                    cursor.SeekToLast();
                } else if (cursor.GetKey() != key) {
                    Y_DEBUG_ABORT_UNLESS(key < cursor.GetKey());
                    cursor.Prev();
                }
                Adjust(cursor);
            }, It);
        }
    };

    /////////////////////////////////////////////////////////////////////////////////////////
    // TFreshSegmentSnapshot
    /////////////////////////////////////////////////////////////////////////////////////////
    template <class TKey, class TMemRec>
    class TFreshSegmentSnapshot<TKey, TMemRec>::TIteratorWOMerge {
    public:
        using TContType = TFreshSegmentSnapshot;

        TIteratorWOMerge(const THullCtxPtr &hullCtx, const TContType *data)
            : It(hullCtx, data)
        {}

        TIteratorWOMerge(const TIteratorWOMerge &) = default;
        TIteratorWOMerge &operator=(const TIteratorWOMerge &) = default;

        bool Valid() const {
            return !Recs.empty();
        }

        void Next() {
            if (!Recs.empty()) {
                Recs.pop_back();
                if (!Recs.empty()) {
                    return; // more records to go with the current key
                }
            }

            if (!It.Valid()) {
                return;
            }

            struct {
                std::vector<std::pair<TKey, TMemRec>>& Recs;

                void AddFromFresh(const TMemRec& memRec, const TRope* /*data*/, const TKey& key, ui64 /*lsn*/) {
                    Recs.emplace_back(key, memRec);
                }

                static constexpr bool HaveToMergeData() { return false; }
            } m{Recs};

            It.PutToMergerAndAdvance(&m);
        }

        void SeekToFirst() {
            Recs.clear();
            It.SeekToFirst();
            Next();
        }

        TKey GetUnmergedKey() const {
            return Recs.back().first;
        }

        TMemRec GetUnmergedMemRec() const {
            return Recs.back().second;
        }

    private:
        TForwardIterator It;
        std::vector<std::pair<TKey, TMemRec>> Recs;
    };

    template <class TKey, class TMemRec>
    void TFreshSegment<TKey, TMemRec>::OutputHtml(const TString &which, IOutputStream &str) const {
        str << "\n";
        HTML(str) {
            DIV_CLASS ("panel panel-default") {
                DIV_CLASS("panel-heading") {
                    STRONG() { str << "Segment: " << which; }
                    str << "    StartTime: " + ToStringLocalTimeUpToSeconds(StartTime);
                    const TFreshOutputEstimate estimate = GetOutputEstimate();
                    str << "    CompactedBytes: " << estimate.GetCharge(OutputGeometry)
                        << "    CompactedChunks: " << estimate.GetChunks(OutputGeometry)
                        << "    ReservedChunks: " << ReservedChunks.size();
                }
                DIV_CLASS("panel-body") {
                    DIV_CLASS("row") {
                        OutputBasicStatHtml(str);
                    }
                    DIV_CLASS("row") {
                        COLLAPSED_BUTTON_CONTENT("appendixdetailsid", "Appendix Details") {
                            AppendixTree.OutputHtml(str);
                        }
                    }
                }
            }
        }
        str << "\n";
    }

    template <class TKey, class TMemRec>
    void TFreshSegment<TKey, TMemRec>::OutputBasicStatHtml(IOutputStream &str) const {
        auto outputFirstLsn = [&str] (ui64 firstLsn) {
            if (firstLsn == ui64(-1)) {
                str << "none";
            } else {
                str << firstLsn;
            }
        };
        HTML(str) {
            TABLE_CLASS ("table table-condensed") {
                TABLEHEAD() {
                    TABLER() {
                        TABLEH() {str << "Source";}
                        TABLEH() {str << "FirstLsn";}
                        TABLEH() {str << "LastLsn";}
                        TABLEH() {str << "ItemsInserted";}
                        TABLEH() {str << "MemDataSize";}
                        TABLEH() {str << "HugeDataSize";}
                    }
                }
                // IndexAndData
                TABLEBODY() {
                    TABLER() {
                        TABLED() { str << IndexAndData->GetIndexBackendName(); }
                        TABLED() { outputFirstLsn(IndexAndData->GetFirstLsn()); }
                        TABLED() { str << IndexAndData->GetLastLsn(); }
                        TABLED() { str << IndexAndData->ElementsInserted(); }
                        TABLED() { str << IndexAndData->GetMemDataSize(); }
                        TABLED() { str << IndexAndData->GetHugeDataSize(); }
                    }
                }
                // AppendixTree
                TABLEBODY() {
                    TABLER() {
                        TABLED() { str << "Appendix"; }
                        TABLED() { outputFirstLsn(AppendixTree.GetFirstLsn()); }
                        TABLED() { str << AppendixTree.GetLastLsn(); }
                        TABLED() { str << AppendixTree.ElementsInserted(); }
                        TABLED() { str << 0; } // don't have data
                        TABLED() { str << 0; } // don't have data
                    }
                }
            }
        }
    }

    template <class TKey, class TMemRec>
    void TFreshSegment<TKey, TMemRec>::OutputProto(NKikimrVDisk::FreshSegmentStat *stat) const {
        NKikimrVDisk::FreshIndexAndDataStat *indexAndData = stat->mutable_index_and_data();
        indexAndData->set_first_lsn(IndexAndData->GetFirstLsn());
        indexAndData->set_last_lsn(IndexAndData->GetLastLsn());
        indexAndData->set_inserted_elements(IndexAndData->ElementsInserted());
        indexAndData->set_mem_data_size(IndexAndData->GetMemDataSize());
        indexAndData->set_huge_data_size(IndexAndData->GetHugeDataSize());
        NKikimrVDisk::FreshAppendixTreeStat *appendixTree = stat->mutable_appendix_tree();
        appendixTree->set_first_lsn(AppendixTree.GetFirstLsn());
        appendixTree->set_last_lsn(AppendixTree.GetLastLsn());
        appendixTree->set_inserted_elements(AppendixTree.ElementsInserted());
    }

} // NKikimr
