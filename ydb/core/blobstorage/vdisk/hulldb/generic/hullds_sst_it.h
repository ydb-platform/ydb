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

    template <>
    class TLevelSegment<TKeyLogoBlob, TMemRecLogoBlob>::TMemIterator : private NLogoBlobIndex::TSplitIndex::TIterator {
        using TBase = NLogoBlobIndex::TSplitIndex::TIterator;
        using TLevelSegment = ::NKikimr::TLevelSegment<TKeyLogoBlob, TMemRecLogoBlob>;

    public:
        TMemIterator(const TLevelSegment* segment)
            : TBase(segment)
        {}

        TMemIterator() = default;

        using TBase::GetMemRec;
        using TBase::Next;
        using TBase::Prev;
        using TBase::Seek;
        using TBase::SeekToFirst;
        using TBase::SeekToLast;
        using TBase::Valid;

        TKeyLogoBlob GetCurKey() const {
            return GetKey();
        }

        template <bool Forward = true, class TRecordMerger>
        void PutToMergerAndAdvance(TRecordMerger* merger) {
            const auto* segment = GetSstPtr();
            merger->AddFromSegment(GetMemRec(), segment->GetOutbound(), GetCurKey(), segment->Info.LastLsn, segment);
            AdvanceHullIterator<Forward>(*this);
        }

        bool operator == (const TMemIterator& it) const {
            return TBase::operator==(it);
        }

        TDiskDataExtractor* GetDiskData(TDiskDataExtractor* extr) const {
            return GetMemRec().GetDiskData(extr, GetOutbound());
        }

        const TLevelSegment* GetSstPtr() const {
            return static_cast<const TLevelSegment*>(GetIndex());
        }

        const TDiskPart* GetOutbound() const {
            return GetSstPtr()->GetOutbound();
        }
    };

    ////////////////////////////////////////////////////////////////////////////
    // TLevelSegment methods
    ////////////////////////////////////////////////////////////////////////////
    template <class TKey, class TMemRec>
    TKey TLevelSegment<TKey, TMemRec>::FirstKey() const {
        TMemIterator it(this);
        it.SeekToFirst();
        return it.GetCurKey();
    }

    template <class TKey, class TMemRec>
    TKey TLevelSegment<TKey, TMemRec>::LastKey() const {
        TMemIterator it(this);
        it.SeekToLast();
        return it.GetCurKey();
    }

} // NKikimr
