#pragma once

#include <stdint.h>

namespace NKikimr::NMiniKQL {

// These IDs are part of the allocator ABI, independent of EMemorySubPool.
enum class EAllocatorPoolV1: uint32_t {
    Default = 0,
    Temporary = 1,
};

struct TAllocatorApiV1 {
    uint32_t Version = 1;
    uint32_t Size = sizeof(TAllocatorApiV1);
    void* Context = nullptr;
    // Return nullptr on failure. Successful allocations must be at least 16-byte aligned.
    // Sizes are payload sizes: sanitizer bookkeeping belongs to the provider.
    // Allocation uses the provider's currently attached allocator, not Context.
    void* (*Allocate)(uint64_t size, EAllocatorPoolV1 pool) noexcept = nullptr;
    void (*Free)(const void* memory, uint64_t size, EAllocatorPoolV1 pool) noexcept = nullptr;
    // Context identifies the parent scope; the provider must already be attached.
    void (*Acquire)(void* context) noexcept = nullptr;
    void (*Release)(void* context) noexcept = nullptr;
    // Mark exceptional teardown for the parent scope, or the attached allocator
    // when Context is null. Call only when an exception escapes an operation.
    void (*OnException)(void* context) noexcept = nullptr;
};

} // namespace NKikimr::NMiniKQL
