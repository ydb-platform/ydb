#include "shared_pool.h"

#include <util/generic/ymath.h>
#include <util/system/align.h>

namespace NActors {
    namespace {
        struct THeader {
            ui64 Magic;
            ui32 Version;
            ui32 ChunkSize;
            ui32 Count;
            ui32 SlotSize;
        };

        constexpr ui64 Magic = 0x5944424d45545231ull;
        constexpr size_t Alignment = 4096;
    }

    TSharedMetricMapping::TSharedMetricMapping(const TString& path, ui32 count, ui32 chunkSize)
        : File(path, OpenAlways | RdWr | CloseOnExec | ARUser | AWUser)
    {
        File.Flock(LOCK_EX | LOCK_NB);
        PayloadOffset = AlignUp(sizeof(THeader) + size_t(count) * sizeof(TSharedMetricSlot), Alignment);
        Stride = AlignUp(size_t(chunkSize), Alignment);
        Y_ENSURE(count && Stride <= (ui64(Max<i64>()) - PayloadOffset) / count,
            "oversized metrics segment " << path);
        ui64 length = PayloadOffset + ui64(count) * Stride;
        if (!File.GetLength()) {
            File.FallocateNoResize(length);
            File.Resize(length);
        }
        Y_ENSURE(ui64(File.GetLength()) == length, "metrics segment size mismatch: " << path);
        Map = std::make_unique<TFileMap>(File, TFileMap::oRdWr);
        Map->Map(0, length);
        auto* header = static_cast<THeader*>(Map->Ptr());
#if defined(__cpp_lib_atomic_ref) && __cpp_lib_atomic_ref >= 201806L
        const ui64 magic = std::atomic_ref(header->Magic).load(std::memory_order_acquire);
#else
        const ui64 magic = __atomic_load_n(&header->Magic, __ATOMIC_ACQUIRE);
#endif
        if (!magic) {
            // Initializing a new zero-filled segment is restartable until publication.
            header->Version = 1;
            header->ChunkSize = chunkSize;
            header->Count = count;
            header->SlotSize = sizeof(TSharedMetricSlot);
#if defined(__cpp_lib_atomic_ref) && __cpp_lib_atomic_ref >= 201806L
            std::atomic_ref(header->Magic).store(Magic, std::memory_order_release);
#else
            __atomic_store_n(&header->Magic, Magic, __ATOMIC_RELEASE);
#endif
        }
        Y_ENSURE(header->Magic == Magic && header->Version == 1 && header->ChunkSize == chunkSize
            && header->Count == count && header->SlotSize == sizeof(TSharedMetricSlot),
            "incompatible metrics segment: " << path);
        for (ui32 i = 0; i < count; ++i) {
            const TSharedMetricSlot* slot = Slot(i);
            if (slot->Publication) {
                Y_ENSURE((slot->Publication >> 1) <= chunkSize && (slot->Publication >> 1)
                    && slot->TimestampStep && slot->CyclesPerSecond > 0 && slot->LineGeneration
                    && slot->Sequence >= slot->LineGeneration, "invalid metrics slot in " << path);
                Sequence = Max(Sequence, slot->Sequence);
            }
        }
    }

    TSharedMetricSlot* TSharedMetricMapping::Slot(ui32 id) const {
        char* base = static_cast<char*>(Map->Ptr()) + sizeof(THeader);
        return reinterpret_cast<TSharedMetricSlot*>(base) + id;
    }

    char* TSharedMetricMapping::Payload(ui32 id) const {
        return static_cast<char*>(Map->Ptr()) + PayloadOffset + id * Stride;
    }

    uint128 MetricStorageKey(const TLineKey& key, const TLineFrontendOps& ops,
            std::span<const TLabel> commonLabels) {
        TString bytes;
        auto number = [&](ui64 n) { bytes.append(reinterpret_cast<const char*>(&n), sizeof(n)); };
        auto string = [&](TStringBuf value) {
            number(value.size());
            if (!value.empty()) {
                bytes.append(value.data(), value.size());
            }
        };
        auto labels = [&](const auto& items) {
            number(items.size());
            for (const auto& item : items) {
                string(item.Name);
                string(item.Value);
            }
        };
        string(key.Name);
        labels(key.Labels);
        labels(commonLabels);
        string(ops.Name);
        string(ops.StorageFormat);
        string(ops.RuntimeFormat);
        number(ops.Fields.size());
        for (const auto& field : ops.Fields) {
            string(field.Name);
            labels(field.Labels);
        }
        return CityHash128(bytes);
    }
} // namespace NActors
