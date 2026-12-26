#include "kqp_arrow_memory_pool.h"

#include <ydb/library/yql/dq/actors/compute/dq_compute_actor_async_io.h>
#include <ydb/library/yql/dq/comp_nodes/operator_memory_quota/dq_operator_memory_quota.h>
#include <yql/essentials/minikql/mkql_alloc.h>

#include <util/generic/yexception.h>
#include <util/system/align.h>

#include <cstdlib>
#include <cstring>
#include <limits>
#include <memory>
#include <new>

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

namespace {

// A buffer can be freed on another thread or outlive the query that paid for it.
struct TQuotedArrowHeader {
    void* Raw;
    NYql::NDq::IMemoryQuotaManager::TWeakPtr Quota;
};

static_assert(ArrowAlignment % alignof(TQuotedArrowHeader) == 0);

} // namespace

arrow::Status TQuotedArrowMemoryPool::Allocate(int64_t size, uint8_t** out) {
    if (size < 0 || !out) {
        return arrow::Status::Invalid("Invalid Arrow allocation request");
    }

    constexpr size_t overhead = sizeof(TQuotedArrowHeader) + ArrowAlignment - 1;
    if (static_cast<uint64_t>(size) > std::numeric_limits<size_t>::max() - overhead) {
        return arrow::Status::CapacityError("Arrow allocation size overflows size_t");
    }

    const auto& quota = NYql::NDq::GetDqArrowMemoryQuota();
    if (quota && size && !quota->AllocateQuota(size, /* isOptional = */ false)) {
        return arrow::Status::OutOfMemory("Arrow memory quota exceeded while allocating ", size, " bytes");
    }

    void* raw = std::malloc(static_cast<size_t>(size) + overhead);
    if (!raw) {
        if (quota && size) {
            quota->FreeQuota(size);
        }
        return arrow::Status::OutOfMemory("Failed to allocate ", size, " bytes");
    }
    auto* aligned = AlignUp(static_cast<uint8_t*>(raw) + sizeof(TQuotedArrowHeader), ArrowAlignment);
    ::new (aligned - sizeof(TQuotedArrowHeader)) TQuotedArrowHeader{raw, quota};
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

void TQuotedArrowMemoryPool::Free(uint8_t* buffer, int64_t size) {
    if (buffer) {
        auto* header = reinterpret_cast<TQuotedArrowHeader*>(buffer - sizeof(TQuotedArrowHeader));
        auto quota = header->Quota.lock();
        void* raw = header->Raw;
        std::destroy_at(header);
        std::free(raw);
        if (quota && size) {
            quota->FreeQuota(size);
        }
    }
}

} // namespace NKikimr::NMiniKQL
