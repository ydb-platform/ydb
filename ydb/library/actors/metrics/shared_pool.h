#pragma once

#include "line_read.h"

#include <util/digest/city.h>
#include <util/system/filemap.h>

#include <atomic>

namespace NActors {
    // Mapped ABI v1. Only fixed-width values and payload bytes cross a restart.
    struct TSharedMetricSlot {
        ui64 KeyLow, KeyHigh;
        ui64 LineGeneration, Sequence;
        i64 BaseCycles;
        ui64 BaseWallMicros;
        double CyclesPerSecond;
        ui64 TimestampStep;
        i64 FirstTs;
        i64 LastTs[2];
        alignas(8) ui64 Publication; // byte count in high bits, last-ts index in bit 0

        void Invalidate() noexcept {
            std::atomic_ref(Publication).exchange(0, std::memory_order_acq_rel);
        }
        // An on-change line stays valid between records. The manager checkpoints
        // both timestamp copies so a racing writer can publish either index.
        static void Extend(i64& timestamp, i64 until) noexcept {
            std::atomic_ref bound(timestamp);
            i64 old = bound.load(std::memory_order_relaxed);
            while (old < until && !bound.compare_exchange_weak(old, until, std::memory_order_relaxed)) {
            }
        }
        void ObserveUntil(i64 until) noexcept {
            Extend(LastTs[0], until);
            Extend(LastTs[1], until);
        }
        void Commit(ui32 bytes, i64 first, i64 last, bool onChange) noexcept {
            std::atomic_ref publication(Publication);
            const ui64 old = publication.load(std::memory_order_relaxed);
            if (!old) {
                FirstTs = first;
            }
            const size_t index = (old ^ 1) & 1;
            if (onChange) {
                Extend(LastTs[index], last);
            } else {
                LastTs[index] = last;
            }
            publication.store((ui64(bytes) << 1) | index, std::memory_order_release);
        }
    };
    static_assert(std::atomic_ref<ui64>::is_always_lock_free);

    class TSharedMetricMapping {
    public:
        TSharedMetricMapping(const TString& path, ui32 count, ui32 chunkSize);
        TSharedMetricSlot* Slot(ui32 id) const;
        char* Payload(ui32 id) const;
        ui64 NextSequence() { return ++Sequence; }

    private:
        TFile File;
        std::unique_ptr<TFileMap> Map;
        size_t PayloadOffset = 0;
        size_t Stride = 0;
        ui64 Sequence = 0;
    };

    uint128 MetricStorageKey(const TLineKey& key, const TLineFrontendOps& ops,
        std::span<const TLabel> commonLabels);
} // namespace NActors
