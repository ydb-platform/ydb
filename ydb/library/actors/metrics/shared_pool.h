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
#if defined(__cpp_lib_atomic_ref) && __cpp_lib_atomic_ref >= 201806L
            std::atomic_ref(Publication).exchange(0, std::memory_order_acq_rel);
#else
            // Older standard libraries such as libcxxcuda11 lack atomic_ref.
            __atomic_exchange_n(&Publication, 0, __ATOMIC_ACQ_REL);
#endif
        }
        // An on-change line stays valid between records. The manager checkpoints
        // both timestamp copies so a racing writer can publish either index.
        static void Extend(i64& timestamp, i64 until) noexcept {
#if defined(__cpp_lib_atomic_ref) && __cpp_lib_atomic_ref >= 201806L
            std::atomic_ref bound(timestamp);
            i64 old = bound.load(std::memory_order_relaxed);
            while (old < until && !bound.compare_exchange_weak(old, until, std::memory_order_relaxed)) {
            }
#else
            i64 old = __atomic_load_n(&timestamp, __ATOMIC_RELAXED);
            while (old < until && !__atomic_compare_exchange_n(&timestamp, &old, until, true, __ATOMIC_RELAXED, __ATOMIC_RELAXED)) {
            }
#endif
        }
        void ObserveUntil(i64 until) noexcept {
            Extend(LastTs[0], until);
            Extend(LastTs[1], until);
        }
        void Commit(ui32 bytes, i64 first, i64 last, bool onChange) noexcept {
#if defined(__cpp_lib_atomic_ref) && __cpp_lib_atomic_ref >= 201806L
            std::atomic_ref publication(Publication);
            ui64 old = publication.load(std::memory_order_relaxed);
#else
            ui64 old = __atomic_load_n(&Publication, __ATOMIC_RELAXED);
#endif
            if (!old) {
                FirstTs = first;
            }
            size_t index = (old ^ 1) & 1;
            if (onChange) {
                Extend(LastTs[index], last);
            } else {
                LastTs[index] = last;
            }
#if defined(__cpp_lib_atomic_ref) && __cpp_lib_atomic_ref >= 201806L
            publication.store((ui64(bytes) << 1) | index, std::memory_order_release);
#else
            __atomic_store_n(&Publication, (ui64(bytes) << 1) | index, __ATOMIC_RELEASE);
#endif
        }
    };
#if defined(__cpp_lib_atomic_ref) && __cpp_lib_atomic_ref >= 201806L
    static_assert(std::atomic_ref<ui64>::is_always_lock_free);
#else
    static_assert(__atomic_always_lock_free(sizeof(ui64), nullptr));
#endif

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
