#pragma once

#include "hullbase_logoblob.h"

#include <ydb/core/blobstorage/vdisk/common/memusage.h>

#include <algorithm>
#include <optional>

namespace NKikimr::NLogoBlobIndex {

#pragma pack(push, 4)
    struct TLogoBlobIdHigh {
        union {
            struct {
                ui64 TabletId; // 8 bytes
                ui64 StepR1 : 24; // 8 bytes
                ui64 Generation : 32;
                ui64 Channel : 8;
            } N;

            ui64 X[2];
        } Raw;

        TLogoBlobIdHigh() {
            Raw.X[0] = Raw.X[1] = 0;
        }

        explicit TLogoBlobIdHigh(const TLogoBlobID& id) {
            Raw.X[0] = id.GetRaw()[0];
            Raw.X[1] = id.GetRaw()[1];
        }

        TLogoBlobIdHigh(ui64 tabletId, ui32 generation, ui32 step, ui8 channel) {
            Raw.N.TabletId = tabletId;
            Raw.N.Channel = channel;
            Raw.N.Generation = generation;
            Raw.N.StepR1 = (step & 0xFFFFFF00ull) >> 8;
        }

        bool operator == (const TLogoBlobIdHigh& r) const {
            return Raw.X[0] == r.Raw.X[0] && Raw.X[1] == r.Raw.X[1];
        }

        bool operator != (const TLogoBlobIdHigh& r) const {
            return !(operator == (r));
        }

        bool operator < (const TLogoBlobIdHigh& r) const {
            return Raw.X[0] != r.Raw.X[0] ? Raw.X[0] < r.Raw.X[0] : Raw.X[1] < r.Raw.X[1];
        }
    };

    static_assert(sizeof(TLogoBlobIdHigh) == 16, "expect sizeof(TLogoBlobIdHigh) == 16");

    struct TLogoBlobIdLow {
        union {
            struct {
                ui64 PartId : 4; // 8 bytes
                ui64 BlobSize : 26;
                ui64 CrcMode : 2;
                ui64 Cookie : 24;
                ui64 StepR2 : 8;
            } N;

            ui64 X;
        } Raw;

        TLogoBlobIdLow() {
            Raw.X = 0;
        }

        explicit TLogoBlobIdLow(const TLogoBlobID& id) {
            Raw.X = id.GetRaw()[2];
        }

        TLogoBlobIdLow(ui32 step, ui32 cookie, ui32 crcMode, ui32 blobSize, ui32 partId) {
            Raw.N.StepR2 = step & 0x000000FFull;
            Raw.N.Cookie = cookie;
            Raw.N.CrcMode = crcMode;
            Raw.N.BlobSize = blobSize;
            Raw.N.PartId = partId;
        }

        bool operator == (const TLogoBlobIdLow& r) const {
            return Raw.X == r.Raw.X;
        }

        bool operator != (const TLogoBlobIdLow& r) const {
            return !(operator == (r));
        }

        bool operator < (const TLogoBlobIdLow& r) const {
            return Raw.X < r.Raw.X;
        }
    };

    static_assert(sizeof(TLogoBlobIdLow) == 8, "expect sizeof(TLogoBlobIdLow) == 8");

    struct TRecHigh {
    private:
        TLogoBlobIdHigh Key;
        ui32 LowRangeEndIndex = 0;

    public:
        TRecHigh(TLogoBlobIdHigh key)
            : Key(key)
        {}

        TLogoBlobIdHigh GetKey() const {
            return ReadUnaligned<TLogoBlobIdHigh>(&Key);
        }

        ui32 GetLowRangeEndIndex() const {
            return LowRangeEndIndex;
        }

        void SetLowRangeEndIndex(ui32 i) {
            LowRangeEndIndex = i;
        }

        bool operator < (const TLogoBlobIdHigh &key) const {
            return GetKey() < key;
        }
    };

    static_assert(sizeof(TRecHigh) == 20, "expect sizeof(TRecHigh) == 20");

    struct TRecLow {
    private:
        TLogoBlobIdLow Key;
        TMemRecLogoBlob MemRec;

    public:
        TRecLow(TLogoBlobIdLow key, TMemRecLogoBlob memRec)
            : Key(key)
            , MemRec(memRec)
        {}

        TLogoBlobIdLow GetKey() const {
            return ReadUnaligned<TLogoBlobIdLow>(&Key);
        }

        TMemRecLogoBlob GetMemRec() const {
            return ReadUnaligned<TMemRecLogoBlob>(&MemRec);
        }

        bool operator < (const TLogoBlobIdLow &key) const {
            return GetKey() < key;
        }
    };

    static_assert(sizeof(TRecLow) == 28, "expect sizeof(TRecLow) == 28");
#pragma pack(pop)

    inline bool StartsHighRun(const TLogoBlobIdHigh& high, const std::optional<TLogoBlobIdHigh>& previous) {
        return !previous || *previous != high;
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
            const TLogoBlobIdHigh high(id);
            const auto previous = IndexHigh.empty() ? std::nullopt : std::optional{IndexHigh.back().GetKey()};
            if (StartsHighRun(high, previous)) {
                IndexHigh.emplace_back(high);
            }
            IndexLow.emplace_back(TLogoBlobIdLow(id), memRec);
            IndexHigh.back().SetLowRangeEndIndex(IndexLow.size());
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
                if (Y_UNLIKELY(Low == Index->IndexLow.begin() + High->GetLowRangeEndIndex())) {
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
                const TLogoBlobIdHigh keyHigh(id);
                High = std::lower_bound(Index->IndexHigh.begin(), Index->IndexHigh.end(), keyHigh);
                Low = LowRangeBegin = GetLowRangeBegin();
                if (High != Index->IndexHigh.end() && High->GetKey() == keyHigh) {
                    const auto rangeEnd = Index->IndexLow.begin() + High->GetLowRangeEndIndex();
                    Low = std::lower_bound(LowRangeBegin, rangeEnd, TLogoBlobIdLow(id));
                    if (Low == rangeEnd) {
                        ++High;
                        LowRangeBegin = Low;
                    }
                }
            }

            TKeyLogoBlob GetKey() const {
                Y_DEBUG_ABORT_UNLESS(Valid());
                const auto high = High->GetKey();
                const auto low = Low->GetKey();
                return TKeyLogoBlob(TLogoBlobID(high.Raw.X[0], high.Raw.X[1], low.Raw.X));
            }

            TMemRecLogoBlob GetMemRec() const {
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
                    (High == Index->IndexHigh.begin() ? 0 : (High - 1)->GetLowRangeEndIndex());
            }

            const TSplitIndex* Index;
            const TRecHigh* High = nullptr;
            const TRecLow* Low = nullptr;
            const TRecLow* LowRangeBegin = nullptr;
        };
    };

} // NKikimr::NLogoBlobIndex
