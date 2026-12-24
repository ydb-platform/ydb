#pragma once

#include "hullds_sst.h"
#include <ydb/core/blobstorage/vdisk/hulldb/base/hullds_heap_it.h>

namespace NKikimr {

    ////////////////////////////////////////////////////////////////////////////
    // TLevelSegment::TMemIterator
    ////////////////////////////////////////////////////////////////////////////
    template <class TKey, class TMemRec>
    class TLevelSegment<TKey, TMemRec>::TMemIterator {
    protected:
        typedef ::NKikimr::TLevelSegment<TKey, TMemRec> TLevelSegment;
        typedef typename TLevelSegment::TRec TRec;

        const TLevelSegment *Segment;
        const TRec *Ptr;

        const TRec *Begin() const {
            return Segment->LoadedIndex.data();
        }

        const TRec *End() const {
            return Segment->LoadedIndex.data() + Segment->LoadedIndex.size();
        }

        TRec *Begin() {
            return const_cast<TLevelSegment *>(Segment)->LoadedIndex.data();
        }

        TRec *End() {
            return const_cast<TLevelSegment *>(Segment)->LoadedIndex.data() + Segment->LoadedIndex.size();
        }

    public:
        TMemIterator(const TLevelSegment *segment)
            : Segment(segment)
            , Ptr(nullptr)
        {}

        TMemIterator()
            : Segment(nullptr)
            , Ptr(nullptr)
        {}

        TMemIterator(const TMemIterator &i) {
            Segment = i.Segment;
            Ptr = i.Ptr;
        }

        TMemIterator &operator=(const TMemIterator &i) {
            Segment = i.Segment;
            Ptr = i.Ptr;
            return *this;
        }

        bool Valid() const {
            return Ptr && Ptr >= Begin() && Ptr < End();
        }

        void Next() {
            Y_DEBUG_ABORT_UNLESS(Ptr && Ptr < End() && Ptr >= Begin());
            ++Ptr;
        }

        void Prev() {
            Y_DEBUG_ABORT_UNLESS(Ptr && Ptr <= End() && Ptr >= Begin());
            --Ptr;
        }

        TKey GetCurKey() const {
            Y_DEBUG_ABORT_UNLESS(Valid());
            return Ptr->GetKey();
        }

        const TMemRec GetMemRec() const {
            Y_DEBUG_ABORT_UNLESS(Valid());
            return Ptr->GetMemRec();
        }

        void SeekToFirst() {
            Ptr = Begin();
        }

        void SeekToLast() {
            Ptr = End();
            --Ptr;
        }

        void Seek(const TKey& key) {
            // Advance to the first entry with a key >= target
            Ptr = ::LowerBound(Begin(), End(), key);
        }

        template <bool Forward = true, class TRecordMerger>
        void PutToMergerAndAdvance(TRecordMerger* merger) {
            merger->AddFromSegment(Ptr->GetMemRec(), Segment->GetOutbound(), GetCurKey(), Segment->Info.LastLsn, Segment);
            AdvanceHullIterator<Forward>(*this);
        }

        bool operator == (const TMemIterator &it) const {
            Y_ABORT_UNLESS(Segment == it.Segment);
            return Ptr == it.Ptr;
        }

        bool operator != (const TMemIterator &it) const {
            return !operator == (it);
        }

        TDiskDataExtractor *GetDiskData(TDiskDataExtractor *extr) const {
            return Ptr->GetMemRec().GetDiskData(extr, Segment->GetOutbound());
        }

        const TLevelSegment *GetSstPtr() const {
            return Segment;
        }

        const TDiskPart *GetOutbound() const {
            return Segment->GetOutbound();
        }
    };

    // Iterates whichever form the SST's index holds. Visit dispatches with one test of the variant index, not with
    // std::visit, which libc++ implements with a table of function pointers that the compiler does not always fold
    // away; the variant is never valueless. The packed accessors are not inlined, so the split path stays small.
    template <>
    class TLevelSegment<TKeyLogoBlob, TMemRecLogoBlob>::TMemIterator {
        using TLevelSegment = ::NKikimr::TLevelSegment<TKeyLogoBlob, TMemRecLogoBlob>;
        using TIterators = TRecIndex<TKeyLogoBlob, TMemRecLogoBlob>::TFormIterator;

        const TLevelSegment* Segment = nullptr;
        TIterators It; // default: a split iterator over no index, i.e. invalid

        template <class TFunc>
        decltype(auto) Visit(TFunc&& f) const {
            static_assert(std::variant_size_v<TIterators> == 2);
            Y_ASSUME(std::get_if<0>(&It) || std::get_if<1>(&It));
            if (const auto* it = std::get_if<0>(&It)) {
                return f(*it);
            }
            return f(*std::get_if<1>(&It));
        }

        template <class TFunc>
        decltype(auto) Visit(TFunc&& f) {
            static_assert(std::variant_size_v<TIterators> == 2);
            Y_ASSUME(std::get_if<0>(&It) || std::get_if<1>(&It));
            if (auto* it = std::get_if<0>(&It)) {
                return f(*it);
            }
            return f(*std::get_if<1>(&It));
        }

    public:
        TMemIterator(const TLevelSegment* segment)
            : Segment(segment)
            , It(segment->MakeIterator())
        {}

        TMemIterator() = default;

        bool Valid() const {
            return Visit([](const auto& it) { return it.Valid(); });
        }

        void Next() {
            Visit([](auto& it) { it.Next(); });
        }

        void Prev() {
            Visit([](auto& it) { it.Prev(); });
        }

        void Seek(const TKeyLogoBlob& key) {
            Visit([&](auto& it) { it.Seek(key); });
        }

        void SeekToFirst() {
            Visit([](auto& it) { it.SeekToFirst(); });
        }

        void SeekToLast() {
            Visit([](auto& it) { it.SeekToLast(); });
        }

        // The packed key comes back as three words, so that both branches join with the key in registers; a
        // TKeyLogoBlob returned from the out-of-line call would land in a stack temporary that the split branch also
        // writes, and the caller's wider load of it misses store forwarding.
        TKeyLogoBlob GetCurKey() const {
            static_assert(std::variant_size_v<TIterators> == 2);
            if (const auto* it = std::get_if<0>(&It)) {
                return it->GetKey();
            }
            const auto raw = std::get_if<1>(&It)->GetCurKeyRaw();
            return TKeyLogoBlob(TLogoBlobID(raw.Raw[0], raw.Raw[1], raw.Raw[2]));
        }

        TMemRecLogoBlob GetMemRec() const {
            return Visit([](const auto& it) { return it.GetMemRec(); });
        }

        template <bool Forward = true, class TRecordMerger>
        void PutToMergerAndAdvance(TRecordMerger* merger) {
            merger->AddFromSegment(GetMemRec(), Segment->GetOutbound(), GetCurKey(), Segment->Info.LastLsn, Segment);
            AdvanceHullIterator<Forward>(*this);
        }

        bool operator == (const TMemIterator& it) const {
            Y_ABORT_UNLESS(Segment == it.Segment);
            return It == it.It;
        }

        TDiskDataExtractor* GetDiskData(TDiskDataExtractor* extr) const {
            return GetMemRec().GetDiskData(extr, GetOutbound());
        }

        const TLevelSegment* GetSstPtr() const {
            return Segment;
        }

        const TDiskPart* GetOutbound() const {
            return Segment->GetOutbound();
        }
    };

} // NKikimr
