#include "mkql_alloc.h"
#include "mkql_udf_service.h"

#include <yql/essentials/public/udf/udf_registrator.h>

#include <arrow/memory_pool.h>

#include <library/cpp/testing/unittest/registar.h>

#include <util/generic/size_literals.h>
#include <util/generic/vector.h>

#include <array>
#include <algorithm>
#include <cstdlib>
#include <thread>

namespace NKikimr::NMiniKQL {

namespace {
template <typename TEntry>
void CheckAllocationListLinks() {
    std::array<size_t, 3> order{0, 1, 2};
    do {
        TEntry root;
        UNIT_ASSERT(root.IsUnlinked());
        root.InitLinks();
        std::array<TEntry, 3> entries;
        for (auto& entry : entries) {
            UNIT_ASSERT(entry.IsUnlinked());
            entry.Link(&root);
        }
        size_t remaining = entries.size();
        for (const auto index : order) {
            entries[index].Unlink();
            UNIT_ASSERT(entries[index].IsUnlinked());
            --remaining;
            auto* previous = &root;
            size_t visited = 0;
            for (auto* entry = root.GetRight(); entry != &root; entry = entry->GetRight()) {
                UNIT_ASSERT(visited++ < remaining);
                UNIT_ASSERT_VALUES_EQUAL(entry->GetLeft(), previous);
                previous = entry;
            }
            UNIT_ASSERT_VALUES_EQUAL(root.GetLeft(), previous);
            UNIT_ASSERT_VALUES_EQUAL(visited, remaining);
        }
    } while (std::next_permutation(order.begin(), order.end()));
}

struct TAllocatorApiProbe {
    std::array<size_t, 2> Allocations{};
    std::array<size_t, 2> Frees{};
    bool Fail = false;
    TAllocState* OuterState = nullptr;
    static inline TAllocatorApiProbe* Current = nullptr;
    TAllocatorApiProbe* Previous = nullptr;

    TAllocatorApiV1 MakeApi() {
        return {.Context = this, .Allocate = &Allocate, .Free = &Free,
                .Acquire = &Acquire,
                .Release = &Release,
                .OnException = [](void*) noexcept {}};
    }

    static void Acquire(void* context) noexcept {
        auto& probe = *static_cast<TAllocatorApiProbe*>(context);
        probe.Previous = Current;
        Current = &probe;
    }

    static void Release(void*) noexcept {
        Current = Current->Previous;
    }

    static void* Allocate(uint64_t size, EAllocatorPoolV1 pool) noexcept {
        auto& probe = *Current;
        ++probe.Allocations[static_cast<size_t>(pool)];
        if (probe.Fail) {
            return nullptr;
        }
        if (probe.OuterState) {
            try {
                return MKQLAllocFastWithSize(size, probe.OuterState, static_cast<EMemorySubPool>(pool));
            } catch (...) {
                return nullptr;
            }
        }
        return std::malloc(size ? size : 1);
    }

    static void Free(const void* memory, uint64_t size, EAllocatorPoolV1 pool) noexcept {
        auto& probe = *Current;
        ++probe.Frees[static_cast<size_t>(pool)];
        if (probe.OuterState) {
            MKQLFreeFastWithSize(memory, size, probe.OuterState, static_cast<EMemorySubPool>(pool));
        } else {
            std::free(const_cast<void*>(memory));
        }
    }
};
} // namespace

Y_UNIT_TEST_SUITE(TMiniKQLAllocatorApiTest) {
Y_UNIT_TEST(PoolsAndSizes) {
    TAllocatorApiProbe probe;
    TScopedAlloc allocator(__LOCATION__, probe.MakeApi());
    for (const auto pool : {EMemorySubPool::Default, EMemorySubPool::Temporary}) {
        for (const size_t size : std::array<size_t, 5>{0, 1, 16, MaxPageUserData, size_t(MaxPageUserData) + 1}) {
            void* memory = MKQLAllocWithSize(size, pool);
            UNIT_ASSERT(memory);
            UNIT_ASSERT_VALUES_EQUAL(reinterpret_cast<uintptr_t>(memory) % MKQL_ALIGNMENT, 0);
            MKQLFreeWithSize(memory, size, pool);
        }
        const auto index = static_cast<size_t>(pool);
        UNIT_ASSERT_VALUES_EQUAL(probe.Allocations[index], 5);
        UNIT_ASSERT_VALUES_EQUAL(probe.Frees[index], 5);
    }
    MKQLFreeWithSize(/*mem=*/nullptr, 0, EMemorySubPool::Default);
    UNIT_ASSERT_VALUES_EQUAL(probe.Frees[0], 5);
}

Y_UNIT_TEST(FailureAndValidation) {
    TAllocatorApiProbe probe;
    auto api = probe.MakeApi();
    api.Version = 2;
    UNIT_ASSERT_EXCEPTION(TScopedAlloc(__LOCATION__, api), yexception);
    api = probe.MakeApi();
    api.Size = 0;
    UNIT_ASSERT_EXCEPTION(TScopedAlloc(__LOCATION__, api), yexception);
    api = probe.MakeApi();
    api.Free = nullptr;
    UNIT_ASSERT_EXCEPTION(TScopedAlloc(__LOCATION__, api), yexception);
    api = probe.MakeApi();
    api.Allocate = nullptr;
    UNIT_ASSERT_EXCEPTION(TScopedAlloc(__LOCATION__, api), yexception);
    api = probe.MakeApi();
    api.OnException = nullptr;
    UNIT_ASSERT_EXCEPTION(TScopedAlloc(__LOCATION__, api), yexception);
    TScopedAlloc allocator(__LOCATION__, probe.MakeApi());
    probe.Fail = true;
    UNIT_ASSERT_EXCEPTION(MKQLAllocWithSize(1, EMemorySubPool::Default), TMemoryLimitExceededException);
}

Y_UNIT_TEST(NestedScopesAndDelayedFree) {
    TAllocatorApiProbe outerProbe;
    TAllocatorApiProbe innerProbe;
    TScopedAlloc outer(__LOCATION__, outerProbe.MakeApi());
    void* memory = MKQLAllocWithSize(16, EMemorySubPool::Temporary);
    {
        TScopedAlloc inner(__LOCATION__, innerProbe.MakeApi(), TAlignedPagePoolCounters(), /*initiallyAcquired=*/false);
        inner.Acquire();
        void* innerMemory = MKQLAllocWithSize(32, EMemorySubPool::Default);
        inner.Release();
        UNIT_ASSERT_VALUES_EQUAL(static_cast<TAllocState*>(TlsAllocState), &outer.Ref());
        inner.Acquire();
        MKQLFreeWithSize(innerMemory, 32, EMemorySubPool::Default);
        inner.Release();
    }
    MKQLFreeWithSize(memory, 16, EMemorySubPool::Temporary);
    UNIT_ASSERT_VALUES_EQUAL(outerProbe.Frees[1], 1);
    UNIT_ASSERT_VALUES_EQUAL(innerProbe.Frees[0], 1);
}
Y_UNIT_TEST(ForwardToOuterAllocator) {
    TScopedAlloc outer(__LOCATION__);
    TAllocatorApiProbe probe;
    probe.OuterState = &outer.Ref();
    {
        TScopedAlloc inner(__LOCATION__, probe.MakeApi());
        UNIT_ASSERT(!inner.UsesNativeParent());
        UNIT_ASSERT_VALUES_EQUAL(static_cast<TAllocState*>(TlsAllocState), &inner.Ref());
        for (const auto pool : {EMemorySubPool::Default, EMemorySubPool::Temporary}) {
            void* memory = MKQLAllocWithSize(32, pool);
            UNIT_ASSERT(outer.GetUsed() > 0);
            UNIT_ASSERT_VALUES_EQUAL(inner.GetUsed(), 0);
            MKQLFreeWithSize(memory, 32, pool);
        }
    }
    UNIT_ASSERT_VALUES_EQUAL(static_cast<TAllocState*>(TlsAllocState), &outer.Ref());
    UNIT_ASSERT_VALUES_EQUAL(probe.Frees[0], 1);
    UNIT_ASSERT_VALUES_EQUAL(probe.Frees[1], 1);
}

Y_UNIT_TEST(ChainedScopeKeepsCurrentAllocator) {
    TScopedAlloc outer(__LOCATION__);
    TScopedAlloc child(__LOCATION__, MakeAllocatorApi(outer), TAlignedPagePoolCounters(), /*initiallyAcquired=*/false);
    UNIT_ASSERT(child.UsesNativeParent());
    child.Acquire();
    UNIT_ASSERT_VALUES_EQUAL(static_cast<TAllocState*>(TlsAllocState), &outer.Ref());
    child.Acquire();
    child.Release();
    child.Release();
    UNIT_ASSERT_VALUES_EQUAL(static_cast<TAllocState*>(TlsAllocState), &outer.Ref());
}

Y_UNIT_TEST(AllocationCallbacksUseCurrentTls) {
    TScopedAlloc first(__LOCATION__);
    const auto api = MakeAllocatorApi(first);
    const auto used = first.GetUsed();
    TScopedAlloc second(__LOCATION__);
    for (const auto pool : {EAllocatorPoolV1::Default, EAllocatorPoolV1::Temporary}) {
        void* memory = api.Allocate(32, pool);
        UNIT_ASSERT(memory);
        UNIT_ASSERT(second.GetUsed() > 0);
        UNIT_ASSERT_VALUES_EQUAL(first.GetUsed(), used);
        api.Free(memory, 32, pool);
    }
}

Y_UNIT_TEST(CaughtExceptionMarksAllocatorTracking) {
    for (const bool withContext : {false, true}) {
        TScopedAlloc allocator(__LOCATION__);
        const auto api = withContext ? MakeAllocatorApi(allocator) : MakeAllocatorApi();
        UNIT_ASSERT(MKQLAllocWithSize(32, EMemorySubPool::Default));
        THolder<TScopedAlloc> otherAllocator;
        if (withContext) {
            otherAllocator = MakeHolder<TScopedAlloc>(__LOCATION__);
        }
        try {
            ythrow yexception() << "allocator exception tracking";
        } catch (...) {
            api.OnException(api.Context);
        }
        UNIT_ASSERT(!UncaughtException());
        // The allocator reclaims the outstanding allocation during teardown.
    }
}

Y_UNIT_TEST(DestroyChildInsideAnotherWorker) {
    TScopedAlloc first(__LOCATION__);
    auto child = MakeHolder<TScopedAlloc>(__LOCATION__, MakeAllocatorApi(first), TAlignedPagePoolCounters(), false);
    {
        TScopedAlloc second(__LOCATION__);
        child.Reset();
        UNIT_ASSERT_VALUES_EQUAL(static_cast<TAllocState*>(TlsAllocState), &second.Ref());
    }
    UNIT_ASSERT_VALUES_EQUAL(static_cast<TAllocState*>(TlsAllocState), &first.Ref());
}

Y_UNIT_TEST(RejectMissingScopeCallbacks) {
    TScopedAlloc outer(__LOCATION__);
    auto api = MakeAllocatorApi(outer);
    api.Release = nullptr;
    UNIT_ASSERT_EXCEPTION(TScopedAlloc(__LOCATION__, api), yexception);
    api = MakeAllocatorApi(outer);
    api.Acquire = nullptr;
    UNIT_ASSERT_EXCEPTION(TScopedAlloc(__LOCATION__, api), yexception);
}

Y_UNIT_TEST(AllocatorServiceMustRemainTheSame) {
    const auto saved = ExternalAllocatorFunctions;
    Y_DEFER {
        ExternalAllocatorFunctions = saved;
    };
    ExternalAllocatorFunctions = {};
    TAllocatorApiProbe probe;
    auto api = probe.MakeApi();
    UNIT_ASSERT_EXCEPTION(ValidateAllocatorService(api), yexception);
    UNIT_ASSERT(!ExternalAllocatorFunctions.Allocate);
    InitializeAllocatorApi(api);
    ValidateAllocatorService(api);
    const auto originalFree = api.Free;
    api.Free = [](const void*, uint64_t, EAllocatorPoolV1) noexcept {};
    UNIT_ASSERT_EXCEPTION(ValidateAllocatorService(api), yexception);
    UNIT_ASSERT_EXCEPTION(InitializeAllocatorApi(api), yexception);
    UNIT_ASSERT(ExternalAllocatorFunctions.Free == originalFree);
}

} // Y_UNIT_TEST_SUITE(TMiniKQLAllocatorApiTest)

Y_UNIT_TEST_SUITE(TMiniKQLAllocTest) {
Y_UNIT_TEST(AllocationListLinks) {
    CheckAllocationListLinks<TAllocState::TListEntry>();
    CheckAllocationListLinks<TAllocState::TPAllocListEntry>();
}

Y_UNIT_TEST(UdfServiceSymbolsFollowAllocator) {
    const auto hostSymbols = GetUdfServiceSymbols();
    const auto* previous = YqlUdfExchangeThreadSymbols(&hostSymbols);
    Y_DEFER {
        YqlUdfExchangeThreadSymbols(previous);
    };
#ifdef MKQL_DISABLE_UDF_SERVICE_DISPATCH
    const auto* expected = &hostSymbols;
#else
    const auto* expected = &GetUdfServiceSymbols();
#endif
    {
        TScopedAlloc alloc(__LOCATION__);
        UNIT_ASSERT_VALUES_EQUAL(YqlUdfGetSymbols(), expected);
        alloc.Acquire();
        alloc.Release();
        UNIT_ASSERT_VALUES_EQUAL(YqlUdfGetSymbols(), expected);
    }
    UNIT_ASSERT_VALUES_EQUAL(YqlUdfGetSymbols(), &hostSymbols);
}

Y_UNIT_TEST(TestPagedArena) {
    TAlignedPagePool pagePool(__LOCATION__);

    {
        TPagedArena arena(&pagePool);
        auto p1 = arena.Alloc(10);
        auto p2 = arena.Alloc(20);
        auto p3 = arena.Alloc(100000);
        auto p4 = arena.Alloc(30);
        arena.Clear();
        auto p5 = arena.Alloc(40);
        Y_UNUSED(p1);
        Y_UNUSED(p2);
        Y_UNUSED(p3);
        Y_UNUSED(p4);
        Y_UNUSED(p5);

        TPagedArena arena2 = std::move(arena);
        auto p6 = arena2.Alloc(50);
        Y_UNUSED(p6);
    }
}

Y_UNIT_TEST(TestDeallocated) {
    TScopedAlloc alloc(__LOCATION__);
#if defined(_asan_enabled_)
    constexpr size_t EXTRA_ALLOCATION_SPACE = NYql::NUdf::SANITIZER_EXTRA_ALLOCATION_SPACE;
#else  // defined(_asan_enabled_)
    constexpr size_t EXTRA_ALLOCATION_SPACE = 0;
#endif // defined(_asan_enabled_)

    void* p1 = TWithDefaultMiniKQLAlloc::AllocWithSize(10);
    void* p2 = TWithDefaultMiniKQLAlloc::AllocWithSize(20);
    const auto freePages = alloc.Ref().GetFreePageCount();
    UNIT_ASSERT_VALUES_EQUAL(alloc.Ref().GetUsed(), TAlignedPagePool::POOL_PAGE_SIZE);
    UNIT_ASSERT_VALUES_EQUAL(alloc.Ref().GetDeallocatedInPages(), 0);
    TWithDefaultMiniKQLAlloc::FreeWithSize(p1, 10);
    UNIT_ASSERT_VALUES_EQUAL(alloc.Ref().GetUsed(), TAlignedPagePool::POOL_PAGE_SIZE);
    UNIT_ASSERT_VALUES_EQUAL(alloc.Ref().GetDeallocatedInPages(), 10 + EXTRA_ALLOCATION_SPACE);
    UNIT_ASSERT_VALUES_EQUAL(alloc.Ref().GetFreePageCount(), freePages);
    TWithDefaultMiniKQLAlloc::FreeWithSize(p2, 20);
    UNIT_ASSERT_VALUES_EQUAL(alloc.Ref().GetUsed(), 0);
    UNIT_ASSERT_VALUES_EQUAL(alloc.Ref().GetDeallocatedInPages(), 0);
    UNIT_ASSERT_VALUES_EQUAL(alloc.Ref().GetFreePageCount(), freePages + 1);
    p1 = TWithDefaultMiniKQLAlloc::AllocWithSize(10);
    UNIT_ASSERT_VALUES_EQUAL(alloc.Ref().GetUsed(), TAlignedPagePool::POOL_PAGE_SIZE);
    UNIT_ASSERT_VALUES_EQUAL(alloc.Ref().GetDeallocatedInPages(), 0);
    UNIT_ASSERT_VALUES_EQUAL(alloc.Ref().GetFreePageCount(), freePages);
    TWithDefaultMiniKQLAlloc::FreeWithSize(p1, 10);
    UNIT_ASSERT_VALUES_EQUAL(alloc.Ref().GetUsed(), 0);
    UNIT_ASSERT_VALUES_EQUAL(alloc.Ref().GetDeallocatedInPages(), 0);
    UNIT_ASSERT_VALUES_EQUAL(alloc.Ref().GetFreePageCount(), freePages + 1);
}

Y_UNIT_TEST(LargeAllocationsRespectMemoryLimit) {
    constexpr std::array<size_t, 3> sizes = {MaxPageUserData + 1, 1_MB, 1_MB + 1};
    for (const size_t size : sizes) {
        TScopedAlloc alloc(__LOCATION__);
        const size_t allocatedSize = NUdf::GetSizeToAlloc(size) + sizeof(TAllocState::TListEntry);
        alloc.SetLimit(allocatedSize);

        void* memory = TWithDefaultMiniKQLAlloc::AllocWithSize(size);
        UNIT_ASSERT(memory);
        UNIT_ASSERT_VALUES_EQUAL(alloc.GetUsed(), allocatedSize);
        UNIT_ASSERT_VALUES_EQUAL(alloc.GetAllocated(), allocatedSize);

        TWithDefaultMiniKQLAlloc::FreeWithSize(memory, size);
        UNIT_ASSERT_VALUES_EQUAL(alloc.GetUsed(), 0);
        UNIT_ASSERT_VALUES_EQUAL(alloc.GetAllocated(), 0);
    }
}

Y_UNIT_TEST(InitiallyAcquired) {
    {
        TScopedAlloc alloc(__LOCATION__);
        UNIT_ASSERT_VALUES_EQUAL(true, alloc.IsAttached());
        {
            auto guard = Guard(alloc);
            UNIT_ASSERT_VALUES_EQUAL(true, alloc.IsAttached());
        }
        UNIT_ASSERT_VALUES_EQUAL(true, alloc.IsAttached());
    }
    {
        TScopedAlloc alloc(__LOCATION__, TAlignedPagePoolCounters(), /*initiallyAcquired=*/false);
        UNIT_ASSERT_VALUES_EQUAL(false, alloc.IsAttached());
        {
            auto guard = Guard(alloc);
            UNIT_ASSERT_VALUES_EQUAL(true, alloc.IsAttached());
        }
        UNIT_ASSERT_VALUES_EQUAL(false, alloc.IsAttached());
    }
}

Y_UNIT_TEST(ZeroSizeAllocationAtPageEnd) {
    TScopedAlloc alloc(__LOCATION__);
    for (const auto memoryPool : {EMemorySubPool::Default, EMemorySubPool::Temporary}) {
        void* first = MKQLAllocFastWithSize(1, &alloc.Ref(), memoryPool);
        auto* page = static_cast<TAllocPageHeader*>(TAllocState::GetPageStart(first));
        const size_t fillerSize = page->Capacity - page->Offset - NYql::NUdf::SANITIZER_EXTRA_ALLOCATION_SPACE - 1;
        void* filler = MKQLAllocFastWithSize(fillerSize, &alloc.Ref(), memoryPool);
        UNIT_ASSERT_VALUES_EQUAL(page->Offset, page->Capacity);

        void* empty = MKQLAllocFastWithSize(0, &alloc.Ref(), memoryPool);
        UNIT_ASSERT_VALUES_EQUAL(TAllocState::GetPageStart(empty), alloc.Ref().CurrentPages[static_cast<TMemorySubPoolIdx>(memoryPool)]);
        MKQLFreeFastWithSize(empty, 0, &alloc.Ref(), memoryPool);
        MKQLFreeFastWithSize(filler, fillerSize, &alloc.Ref(), memoryPool);
        MKQLFreeFastWithSize(first, 1, &alloc.Ref(), memoryPool);
        UNIT_ASSERT_VALUES_EQUAL(alloc.Ref().GetUsed(), 0);
    }
}

Y_UNIT_TEST(ZeroSizeAllocationOnEmptyPool) {
    TScopedAlloc alloc(__LOCATION__);
    for (const auto memoryPool : {EMemorySubPool::Default, EMemorySubPool::Temporary}) {
        void* empty = MKQLAllocFastWithSize(0, &alloc.Ref(), memoryPool);
        MKQLFreeFastWithSize(empty, 0, &alloc.Ref(), memoryPool);
        UNIT_ASSERT_VALUES_EQUAL(alloc.Ref().GetUsed(), 0);
    }
}

#if !defined(_asan_enabled_)
Y_UNIT_TEST(ArrowAllocateZeroSize) {
    if (IsDefaultAllocatorUsed() || GetArrowAllocator() != nullptr) {
        return;
    }

    // Choose small enough pieces to hit arena (using some internal knowledge)
    const auto pieceSize = AlignUp<size_t>(1, ArrowAlignment);
    UNIT_ASSERT_EQUAL(0, (TAllocState::POOL_PAGE_SIZE - sizeof(TMkqlArrowHeader)) % pieceSize);
    const auto pieceCount = (TAllocState::POOL_PAGE_SIZE - sizeof(TMkqlArrowHeader)) / pieceSize;
    void** ptrs = new void*[pieceCount];

    // Populate the current page on arena to maximum offset
    TScopedAlloc alloc(__LOCATION__);
    for (auto i = 0UL; i < pieceCount; ++i) {
        ptrs[i] = MKQLArrowAllocate(pieceSize);
    }

    // Check all pieces are on the same page
    void* pageStart = TAllocState::GetPageStart(ptrs[0]);
    for (auto i = 1UL; i < pieceCount; ++i) {
        UNIT_ASSERT_VALUES_EQUAL(pageStart, TAllocState::GetPageStart(ptrs[i]));
    }

    // Allocate zero-sized piece twice and check it's the same address
    void* ptrZero1 = MKQLArrowAllocate(0);
    void* ptrZero2 = MKQLArrowAllocate(0);
    UNIT_ASSERT_VALUES_EQUAL(ptrZero1, ptrZero2);

    // Allocate one more small piece and check that it's on another page - different from zero-sized piece
    void* ptrOne = MKQLArrowAllocate(1);
    UNIT_ASSERT_VALUES_UNEQUAL(pageStart, TAllocState::GetPageStart(ptrOne));
    UNIT_ASSERT_VALUES_UNEQUAL(TAllocState::GetPageStart(ptrZero1), TAllocState::GetPageStart(ptrOne));

    // Untrack zero-sized piece
    MKQLArrowUntrack(ptrZero1);

    // Deallocate all the stuff
    for (auto i = 0UL; i < pieceCount; ++i) {
        MKQLArrowFree(ptrs[i], pieceSize);
    }
    MKQLArrowFree(ptrZero1, 0);
    MKQLArrowFree(ptrZero2, 0);
    MKQLArrowFree(ptrOne, 1);

    delete[] ptrs;
}
#endif

Y_UNIT_TEST(ArrowFreeWithWrongSizeIsDetected) {
    TScopedAlloc alloc(__LOCATION__);

    constexpr ui64 smallSize = 1_KB;
    void* onArena = MKQLArrowAllocate(smallSize);

    const ui64 wrongSize = IsDefaultAllocatorUsed() ? smallSize / 2 : 32_KB;
    UNIT_ASSERT_EXCEPTION(MKQLArrowFree(onArena, wrongSize), yexception);

    MKQLArrowFree(onArena, smallSize);
}

Y_UNIT_TEST(ArrowArenaPageOutlivesAllocator) {
    if (IsDefaultAllocatorUsed() || GetArrowAllocator() != nullptr) {
        return;
    }

    constexpr ui64 smallSize = 1_KB;
    constexpr ui64 largeSize = 32_KB; // > ArrowSizeForArena

    void* escaped = nullptr;
    {
        TScopedAlloc alloc(__LOCATION__);
        alloc.DisableStrictAllocationCheck(); // the page held by the escaped buffer is reported as lost memory
        escaped = MKQLArrowAllocate(smallSize);
    }

    const void* escapedPage = TAllocState::GetPageStart(escaped);

    {
        TScopedAlloc alloc(__LOCATION__);
        void* large = MKQLArrowAllocate(largeSize);
        UNIT_ASSERT_VALUES_UNEQUAL(escapedPage, TAllocState::GetPageStart(large));

        void* small = MKQLArrowAllocate(smallSize);
        UNIT_ASSERT_VALUES_UNEQUAL(escapedPage, TAllocState::GetPageStart(small));

        MKQLArrowFree(large, largeSize);
        MKQLArrowFree(small, smallSize);
    }

    MKQLArrowFree(escaped, smallSize);
}

Y_UNIT_TEST(ArrowArenaPageIsReleasedOnce) {
    if (IsDefaultAllocatorUsed() || GetArrowAllocator() != nullptr) {
        return;
    }

    constexpr ui64 size = 1_KB;
    constexpr ui64 pageSize = TAllocState::POOL_PAGE_SIZE;

    void* escaped = nullptr;
    ui64 arenaPool = 0;
    i64 allPools = 0;
    {
        TScopedAlloc alloc(__LOCATION__);
        alloc.DisableStrictAllocationCheck(); // the page held by the escaped buffer is reported as lost memory
        escaped = MKQLArrowAllocate(size);
        arenaPool = TAlignedPagePool::GetGlobalPagePoolSize();
        allPools = GetTotalFreeListBytes();
    }

    UNIT_ASSERT_VALUES_EQUAL(TAlignedPagePool::GetGlobalPagePoolSize(), arenaPool);
    UNIT_ASSERT_VALUES_EQUAL(GetTotalFreeListBytes(), allPools);

    const auto mmapedBytes = GetTotalMmapedBytes();
    MKQLArrowFree(escaped, size);

    UNIT_ASSERT_VALUES_EQUAL(TAlignedPagePool::GetGlobalPagePoolSize(), arenaPool + pageSize);
    UNIT_ASSERT_VALUES_EQUAL(GetTotalFreeListBytes(), allPools + static_cast<i64>(pageSize));
    UNIT_ASSERT_VALUES_EQUAL(GetTotalMmapedBytes(), mmapedBytes);
}

Y_UNIT_TEST(ArrowArenaBuffersAreFreedByForeignThread) {
    if (IsDefaultAllocatorUsed() || GetArrowAllocator() != nullptr) {
        return;
    }

    constexpr ui64 size = 64;
    constexpr size_t count = 100;

    TScopedAlloc alloc(__LOCATION__);

    std::array<void*, count> escaped;
    for (auto& ptr : escaped) {
        ptr = MKQLArrowAllocate(size);
    }
    const void* page = TAllocState::GetPageStart(escaped.front());
    MKQLArrowUntrack(escaped.front());

    // The owner keeps allocating on the same page while its buffers are being freed.
    std::thread foreign([&escaped] {
        for (void* ptr : escaped) {
            MKQLArrowFree(ptr, size);
        }
    });

    std::array<void*, count> own;
    for (auto& ptr : own) {
        ptr = MKQLArrowAllocate(size);
    }
    foreign.join();

    for (void* ptr : escaped) {
        UNIT_ASSERT_VALUES_EQUAL(page, TAllocState::GetPageStart(ptr));
    }
    for (void* ptr : own) {
        UNIT_ASSERT_VALUES_EQUAL(page, TAllocState::GetPageStart(ptr));
        MKQLArrowFree(ptr, size);
    }
}

Y_UNIT_TEST(ArrowArenaPageIsReleasedByForeignThread) {
    if (IsDefaultAllocatorUsed() || GetArrowAllocator() != nullptr) {
        return;
    }

    constexpr ui64 size = 1_KB;

    TScopedAlloc alloc(__LOCATION__);

    void* escaped = MKQLArrowAllocate(size);
    const void* page = TAllocState::GetPageStart(escaped);
    MKQLArrowUntrack(escaped);

    // Exhaust the page, so the escaped buffer holds the last reference to it.
    TVector<void*> own;
    void* next = MKQLArrowAllocate(size);
    while (TAllocState::GetPageStart(next) == page) {
        own.push_back(next);
        next = MKQLArrowAllocate(size);
    }
    for (void* ptr : own) {
        MKQLArrowFree(ptr, size);
    }

    const auto arenaPool = TAlignedPagePool::GetGlobalPagePoolSize();
    const auto mmapedBytes = GetTotalMmapedBytes();

    std::thread foreign([escaped] {
        MKQLArrowFree(escaped, size);
    });
    foreign.join();

    UNIT_ASSERT_VALUES_EQUAL(TAlignedPagePool::GetGlobalPagePoolSize(), arenaPool + TAllocState::POOL_PAGE_SIZE);
    UNIT_ASSERT_VALUES_EQUAL(GetTotalMmapedBytes(), mmapedBytes);

    MKQLArrowFree(next, size);
}

Y_UNIT_TEST(ArrowAllocateWithDefaultArrowAllocator) {
    SetArrowAllocator(arrow::default_memory_pool());
    UNIT_ASSERT(GetArrowAllocator() != nullptr);
    UNIT_ASSERT_VALUES_EQUAL(GetArrowAllocator(), arrow::default_memory_pool());

    TScopedAlloc alloc(__LOCATION__);
    constexpr ui64 size = 1_KB;
    auto* ptr = MKQLArrowAllocate(size);
    UNIT_ASSERT(ptr);

    MKQLArrowFree(ptr, size);
}

} // Y_UNIT_TEST_SUITE(TMiniKQLAllocTest)

} // namespace NKikimr::NMiniKQL
