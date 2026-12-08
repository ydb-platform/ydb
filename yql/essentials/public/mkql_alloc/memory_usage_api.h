#pragma once

#include <stdint.h>

namespace NKikimr::NMiniKQL {

struct TMemoryUsageStatsV1 {
    uint64_t Allocated;
    uint64_t Freed;
    uint64_t Peak;
};

// The header, its Context and callbacks must outlive every tracked value.
// Context is interpreted only by the provider callbacks.
struct TMemoryUsageApiV1 {
    uint32_t Version = 1;
    uint32_t Size = sizeof(TMemoryUsageApiV1);
    void* Context = nullptr;
    // False means allocation failed; accounting remains unchanged.
    bool (*Take)(void*, const void*, uint64_t, const char*, uint64_t, uint32_t) noexcept = nullptr;
    void (*Return)(void*, const void*, uint64_t) noexcept = nullptr;
    TMemoryUsageStatsV1 (*GetStats)(void*) noexcept = nullptr;
    // Preserve exceptional teardown when a boundary catches the exception.
    // Call only after an exception escaped an operation using this tracker.
    void (*OnException)(void*) noexcept = nullptr;
};

using TMemoryUsageInfo = TMemoryUsageApiV1;

} // namespace NKikimr::NMiniKQL
