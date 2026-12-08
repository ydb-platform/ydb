#include "mkql_alloc.h"
#include "defs.h"

namespace NKikimr::NMiniKQL {

constinit TAllocatorFunctions ExternalAllocatorFunctions{};

namespace {
void* Allocate(uint64_t size, EAllocatorPoolV1 pool) noexcept {
    try {
        return MKQLAllocWithSize(size, static_cast<EMemorySubPool>(pool));
    } catch (...) {
        return nullptr;
    }
}

void Free(const void* memory, uint64_t size, EAllocatorPoolV1 pool) noexcept {
    MKQLFreeWithSize(memory, size, static_cast<EMemorySubPool>(pool));
}

void Acquire(void*) noexcept {
    Y_ABORT_UNLESS(TlsAllocState, "Allocator provider must already be attached");
}

void Release(void*) noexcept {
}

void OnException(void* context) noexcept {
    auto* state = context ? &static_cast<TScopedAlloc*>(context)->Ref() : static_cast<TAllocState*>(TlsAllocState);
    Y_ABORT_UNLESS(state, "Allocator provider must be attached");
    state->InvalidateMemInfo();
    state->DisableStrictAllocationCheck();
}
} // namespace

TScopedAlloc* GetNativeAllocator(const TAllocatorApiV1& allocatorApi) noexcept {
    return allocatorApi.Allocate == &Allocate && allocatorApi.Free == &Free && allocatorApi.Acquire == &Acquire && allocatorApi.Release == &Release
               ? static_cast<TScopedAlloc*>(allocatorApi.Context)
               : nullptr;
}

void InitializeAllocatorApi(const TAllocatorApiV1& allocatorApi) {
    MKQL_ENSURE(allocatorApi.Version == 1 && allocatorApi.Size >= sizeof(TAllocatorApiV1), "Unsupported allocator API table");
    MKQL_ENSURE(allocatorApi.Allocate && allocatorApi.Free && allocatorApi.Acquire && allocatorApi.Release && allocatorApi.OnException, "Incomplete allocator API callbacks");
    // These callbacks use host TLS and must outlive all values emitted by this module.
    MKQL_ENSURE(!ExternalAllocatorFunctions.Allocate ||
                    (ExternalAllocatorFunctions.Allocate == allocatorApi.Allocate && ExternalAllocatorFunctions.Free == allocatorApi.Free),
                "Cannot mix allocator service providers in one module");
    ExternalAllocatorFunctions = {.Allocate = allocatorApi.Allocate, .Free = allocatorApi.Free};
}

void ValidateAllocatorService(const TAllocatorApiV1& allocatorApi) {
    MKQL_ENSURE(allocatorApi.Version == 1 && allocatorApi.Size >= sizeof(TAllocatorApiV1), "Unsupported allocator API table");
    MKQL_ENSURE(allocatorApi.Allocate && allocatorApi.Free && allocatorApi.Acquire && allocatorApi.Release && allocatorApi.OnException, "Incomplete allocator API callbacks");
    MKQL_ENSURE(ExternalAllocatorFunctions.Allocate, "Allocator service is not initialized");
    MKQL_ENSURE(ExternalAllocatorFunctions.Allocate == allocatorApi.Allocate && ExternalAllocatorFunctions.Free == allocatorApi.Free,
                "Cannot mix allocator service providers in one module");
}

TAllocatorApiV1 MakeAllocatorApi() {
    return {.Allocate = &Allocate,
            .Free = &Free,
            .Acquire = &Acquire,
            .Release = &Release,
            .OnException = &OnException};
}

TAllocatorApiV1 MakeAllocatorApi(TScopedAlloc& allocator) {
    auto allocatorApi = MakeAllocatorApi();
    allocatorApi.Context = &allocator;
    return allocatorApi;
}
} // namespace NKikimr::NMiniKQL
