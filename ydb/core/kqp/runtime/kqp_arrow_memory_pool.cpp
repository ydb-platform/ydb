#include "kqp_arrow_memory_pool.h"

#include <yql/essentials/minikql/mkql_alloc.h>

#include <util/generic/yexception.h>
#include <util/system/align.h>

#include <cstdlib>
#include <cstring>
#include <limits>

namespace NKikimr::NMiniKQL {

arrow::Status TArrowMemoryPool::Allocate(int64_t size, uint8_t** out) {
    Y_ENSURE(size >= 0 && out);
    *out = (uint8_t*)NMiniKQL::MKQLArrowAllocate(size);
    UpdateAllocatedBytes(size);
    return arrow::Status::OK();
}

arrow::Status TArrowMemoryPool::Reallocate(int64_t old_size, int64_t new_size, uint8_t** ptr) {
    Y_ENSURE(old_size >= 0 && new_size >= 0 && ptr);
    auto* res = NMiniKQL::MKQLArrowAllocate(new_size);
    memcpy(res, *ptr, Min(old_size, new_size));
    NMiniKQL::MKQLArrowFree(*ptr, old_size);
    *ptr = (uint8_t*)res;
    UpdateAllocatedBytes(new_size - old_size);
    return arrow::Status::OK();
}

void TArrowMemoryPool::Free(uint8_t* buffer, int64_t size) {
    Y_ENSURE(size >= 0);
    NMiniKQL::MKQLArrowFree(buffer, size);
    UpdateAllocatedBytes(-size);
}

arrow::Status TQuotedArrowMemoryPool::Allocate(int64_t size, uint8_t** out) {
    if (size < 0 || !out) {
        return arrow::Status::Invalid("Invalid Arrow allocation request");
    }

    constexpr size_t alignment = 64;
    constexpr size_t overhead = sizeof(void*) + alignment - 1;
    if (static_cast<uint64_t>(size) > std::numeric_limits<size_t>::max() - overhead) {
        return arrow::Status::CapacityError("Arrow allocation size overflows size_t");
    }
    void* raw = std::malloc(static_cast<size_t>(size) + overhead);
    if (!raw) {
        return arrow::Status::OutOfMemory("Failed to allocate ", size, " bytes");
    }
    // Keep the malloc pointer immediately before the aligned Arrow buffer for Free().
    auto* aligned = AlignUp(static_cast<uint8_t*>(raw) + sizeof(raw), alignment);
    std::memcpy(aligned - sizeof(raw), &raw, sizeof(raw));
    *out = aligned;
    return arrow::Status::OK();
}

arrow::Status TQuotedArrowMemoryPool::Reallocate(int64_t old_size, int64_t new_size, uint8_t** ptr) {
    if (old_size < 0 || !ptr || (!*ptr && old_size != 0)) {
        return arrow::Status::Invalid("Invalid Arrow reallocation request");
    }
    uint8_t* replacement;
    ARROW_RETURN_NOT_OK(Allocate(new_size, &replacement));
    if (auto copySize = Min(old_size, new_size)) {
        std::memcpy(replacement, *ptr, copySize);
    }
    Free(*ptr, old_size);
    *ptr = replacement;
    return arrow::Status::OK();
}

void TQuotedArrowMemoryPool::Free(uint8_t* buffer, int64_t) {
    if (buffer) {
        void* raw;
        std::memcpy(&raw, buffer - sizeof(raw), sizeof(raw));
        std::free(raw);
    }
}

} // namespace NKikimr::NMiniKQL
