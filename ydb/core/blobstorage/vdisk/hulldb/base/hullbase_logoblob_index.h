#pragma once

#include "hullbase_logoblob.h"

#include <ydb/core/blobstorage/vdisk/common/memusage.h>

#include <algorithm>

namespace NKikimr::NLogoBlobIndex {

    // High key: TabletId, Channel and Generation. Step is kept in the low part, because tablets that advance
    // Step on every commit would otherwise start a new high record for almost every record.
    struct TRecHigh {
        // TLogoBlobID::GetRaw()[1] is Channel:8 | Generation:32 | the high 24 bits of Step;
        // the low 8 bits of Step start TLogoBlobID::GetRaw()[2].
        static constexpr ui32 StepHighBits = 24;
        static constexpr ui32 StepLowBits = 8;

        ui64 TabletId;
        ui64 ChannelGeneration; // Channel << 32 | Generation
        ui32 LowRangeEndIndex = 0;

        explicit TRecHigh(const TLogoBlobID& id)
            : TabletId(id.GetRaw()[0])
            , ChannelGeneration(id.GetRaw()[1] >> StepHighBits)
        {}

        // TLogoBlobID::GetRaw()[1] of a blob in this high record with the given Step
        ui64 Raw1(ui32 step) const {
            return ChannelGeneration << StepHighBits | step >> StepLowBits;
        }

        bool SameKey(const TRecHigh& r) const {
            return TabletId == r.TabletId && ChannelGeneration == r.ChannelGeneration;
        }

        bool operator < (const TRecHigh& r) const {
            return TabletId != r.TabletId ? TabletId < r.TabletId : ChannelGeneration < r.ChannelGeneration;
        }
    };

    static_assert(sizeof(TRecHigh) == 24, "expect sizeof(TRecHigh) == 24");
    static_assert(alignof(TRecHigh) == 8, "expect alignof(TRecHigh) == 8");

    // Field order keeps every field naturally aligned;
    // 32-byte alignment keeps every record within a cache line.
    struct alignas(32) TRecLow {
        ui64 Raw2; // TLogoBlobID::GetRaw()[2]: Step & 0xFF | Cookie | CrcMode | BlobSize | PartId
        TMemRecLogoBlob MemRec;
        ui32 Step;

        explicit TRecLow(const TLogoBlobID& id, const TMemRecLogoBlob& memRec = {})
            : Raw2(id.GetRaw()[2])
            , MemRec(memRec)
            , Step(id.Step())
        {}

        const TMemRecLogoBlob& GetMemRec() const {
            return MemRec;
        }

        bool operator < (const TRecLow& r) const {
            return Step != r.Step ? Step < r.Step : Raw2 < r.Raw2;
        }
    };

    static_assert(sizeof(TRecLow) == 32, "expect sizeof(TRecLow) == 32");
    static_assert(alignof(TRecLow) == 32, "expect alignof(TRecLow) == 32");
    static_assert(offsetof(TRecLow, MemRec) == 8, "expect offsetof(TRecLow, MemRec) == 8");

    inline TLogoBlobID MakeLogoBlobId(const TRecHigh& high, const TRecLow& low) {
        return TLogoBlobID(high.TabletId, high.Raw1(low.Step), low.Raw2);
    }

    // High records delimit consecutive runs of equal high key bits in the low records.
    struct TSplitIndex {
        TTrackableVector<TRecHigh> IndexHigh;
        TTrackableVector<TRecLow> IndexLow;

        explicit TSplitIndex(const TMemoryConsumer& consumer)
            : IndexHigh(TMemoryConsumer(consumer))
            , IndexLow(TMemoryConsumer(consumer))
        {}

        // Append records in key order. Equal keys share a high record too.
        void Append(const TKeyLogoBlob& key, const TMemRecLogoBlob& memRec) {
            const auto id = key.LogoBlobID();
            const TRecHigh high(id);
            if (IndexHigh.empty() || !IndexHigh.back().SameKey(high)) {
                IndexHigh.push_back(high);
            }
            IndexLow.emplace_back(id, memRec);
            IndexHigh.back().LowRangeEndIndex = IndexLow.size();
        }

        class TIterator {
        public:
            explicit TIterator(const TSplitIndex* index = nullptr)
                : Index(index)
            {}

            bool Valid() const {
                return Index && Low && Low < Index->IndexLow.end();
            }

            void Next() {
                Y_DEBUG_ABORT_UNLESS(Valid());
                ++Low;
                if (Y_UNLIKELY(Low == Index->IndexLow.begin() + High->LowRangeEndIndex)) {
                    ++High;
                    LowRangeBegin = Low;
                }
            }

            void Prev() {
                Y_DEBUG_ABORT_UNLESS(Index && Low && Low <= Index->IndexLow.end());
                if (Y_UNLIKELY(Low == LowRangeBegin)) {
                    if (High == Index->IndexHigh.begin()) {
                        Low = nullptr;
                        return;
                    }
                    --High;
                    LowRangeBegin = GetLowRangeBegin();
                }
                --Low;
            }

            void SeekToFirst() {
                Y_DEBUG_ABORT_UNLESS(Index);
                High = Index->IndexHigh.begin();
                Low = LowRangeBegin = Index->IndexLow.begin();
            }

            void SeekToLast() {
                Y_DEBUG_ABORT_UNLESS(Index);
                High = Index->IndexHigh.end();
                Low = LowRangeBegin = Index->IndexLow.end();
                if (!Index->IndexLow.empty()) {
                    Prev();
                }
            }

            void Seek(const TKeyLogoBlob& key) {
                Y_DEBUG_ABORT_UNLESS(Index);
                const auto id = key.LogoBlobID();
                const TRecHigh keyHigh(id);
                High = std::lower_bound(Index->IndexHigh.begin(), Index->IndexHigh.end(), keyHigh);
                Low = LowRangeBegin = GetLowRangeBegin();
                if (High != Index->IndexHigh.end() && High->SameKey(keyHigh)) {
                    const auto rangeEnd = Index->IndexLow.begin() + High->LowRangeEndIndex;
                    Low = std::lower_bound(LowRangeBegin, rangeEnd, TRecLow(id));
                    if (Low == rangeEnd) {
                        ++High;
                        LowRangeBegin = Low;
                    }
                }
            }

            TKeyLogoBlob GetKey() const {
                Y_DEBUG_ABORT_UNLESS(Valid());
                return TKeyLogoBlob(MakeLogoBlobId(*High, *Low));
            }

            const TMemRecLogoBlob& GetMemRec() const {
                Y_DEBUG_ABORT_UNLESS(Valid());
                return Low->GetMemRec();
            }

            size_t GetPosition() const {
                Y_DEBUG_ABORT_UNLESS(Valid());
                return Low - Index->IndexLow.begin();
            }

            bool operator==(const TIterator& other) const {
                Y_ABORT_UNLESS(Index == other.Index);
                return High == other.High && Low == other.Low;
            }

        protected:
            const TSplitIndex* GetIndex() const {
                return Index;
            }

        private:
            const TRecLow* GetLowRangeBegin() const {
                return Index->IndexLow.begin() +
                    (High == Index->IndexHigh.begin() ? 0 : (High - 1)->LowRangeEndIndex);
            }

            const TSplitIndex* Index;
            const TRecHigh* High = nullptr;
            const TRecLow* Low = nullptr;
            const TRecLow* LowRangeBegin = nullptr;
        };
    };

} // NKikimr::NLogoBlobIndex
