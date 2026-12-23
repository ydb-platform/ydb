#pragma once

#include <ydb/core/blobstorage/vdisk/hulldb/base/hullbase_logoblob_index.h>
#include <ydb/core/blobstorage/vdisk/hulldb/base/hullbase_rec.h>

namespace NKikimr {

    template <class TKey, class TMemRec>
    class TFreshPackedIndex {
        TTrackableVector<TIndexRecord<TKey, TMemRec>> Records;
        TTrackableVector<ui64> Lsns;

    public:
        static constexpr size_t GetPackedBytes(size_t records, size_t /* highKeys */) {
            return records * (sizeof(TIndexRecord<TKey, TMemRec>) + sizeof(ui64));
        }

        TFreshPackedIndex(const TMemoryConsumer& consumer, size_t records, size_t /* highKeys */)
            : Records(TMemoryConsumer(consumer))
            , Lsns(TMemoryConsumer(consumer))
        {
            Records.reserve(records);
            Lsns.reserve(records);
        }

        void Put(const TKey& key, const TMemRec& memRec, ui64 lsn) {
            Records.emplace_back(key, memRec);
            Lsns.push_back(lsn);
        }

        class TIterator {
        public:
            TIterator() = default;

            explicit TIterator(const TFreshPackedIndex* index)
                : Index(index)
            {}

            bool Valid() const {
                return Index && Position < Index->Records.size();
            }

            void Next() {
                Y_DEBUG_ABORT_UNLESS(Valid());
                ++Position;
            }

            void Prev() {
                Y_DEBUG_ABORT_UNLESS(Index && Position <= Index->Records.size());
                Position = Position ? Position - 1 : InvalidPosition;
            }

            void SeekToFirst() {
                Position = 0;
            }

            void SeekToLast() {
                Position = Index->Records.size();
                Prev();
            }

            void Seek(const TKey& key) {
                const auto& records = Index->Records;
                Position = std::lower_bound(records.begin(), records.end(), key) - records.begin();
            }

            TKey GetKey() const {
                Y_DEBUG_ABORT_UNLESS(Valid());
                return Index->Records[Position].GetKey();
            }

            TMemRec GetMemRec() const {
                Y_DEBUG_ABORT_UNLESS(Valid());
                return Index->Records[Position].GetMemRec();
            }

            ui64 GetLsn() const {
                Y_DEBUG_ABORT_UNLESS(Valid());
                return Index->Lsns[Position];
            }

        private:
            static constexpr size_t InvalidPosition = Max<size_t>();
            const TFreshPackedIndex* Index = nullptr;
            size_t Position = InvalidPosition;
        };
    };

    template <>
    class TFreshPackedIndex<TKeyLogoBlob, TMemRecLogoBlob> : private NLogoBlobIndex::TSplitIndex {
        TTrackableVector<ui64> Lsns;

    public:
        static constexpr size_t GetPackedBytes(size_t records, size_t highKeys) {
            return records * (sizeof(NLogoBlobIndex::TRecLow) + sizeof(ui64))
                + highKeys * sizeof(NLogoBlobIndex::TRecHigh);
        }

        TFreshPackedIndex(const TMemoryConsumer& consumer, size_t records, size_t highKeys)
            : TSplitIndex(consumer)
            , Lsns(TMemoryConsumer(consumer))
        {
            Y_ABORT_UNLESS(records <= Max<ui32>());
            IndexHigh.reserve(highKeys);
            IndexLow.reserve(records);
            Lsns.reserve(records);
        }

        void Put(const TKeyLogoBlob& key, const TMemRecLogoBlob& memRec, ui64 lsn) {
            Append(key, memRec);
            Lsns.push_back(lsn);
        }

        class TIterator : private NLogoBlobIndex::TSplitIndex::TIterator {
            using TBase = NLogoBlobIndex::TSplitIndex::TIterator;

        public:
            TIterator() = default;

            explicit TIterator(const TFreshPackedIndex* index)
                : TBase(index)
            {}

            using TBase::GetKey;
            using TBase::GetMemRec;
            using TBase::Next;
            using TBase::Prev;
            using TBase::Seek;
            using TBase::SeekToFirst;
            using TBase::SeekToLast;
            using TBase::Valid;

            ui64 GetLsn() const {
                return static_cast<const TFreshPackedIndex*>(GetIndex())->Lsns[GetPosition()];
            }
        };
    };

} // NKikimr
