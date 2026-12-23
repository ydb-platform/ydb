#include "defs.h"
#include "mkql_alloc.h"
#ifndef MKQL_DISABLE_UDF_SERVICE_DISPATCH
    #include "mkql_udf_service.h"
#endif

#include <yql/essentials/public/udf/udf_value.h>

#include <util/system/align.h>
#include <util/generic/scope.h>

namespace NKikimr {

namespace {

arrow::MemoryPool* ArrowAllocator = nullptr;

} // namespace

void SetArrowAllocator(arrow::MemoryPool* allocator) {
    // TODO: check that we didn't already used the MKQL allocator
    MKQL_ENSURE(allocator, "Arrow allocator must not be null");
    MKQL_ENSURE(!ArrowAllocator || ArrowAllocator == allocator, "Arrow allocator is already set to a different pool");
    ArrowAllocator = allocator;
}

arrow::MemoryPool* GetArrowAllocator() {
    return ArrowAllocator;
}

} // namespace NKikimr

namespace NKikimr::NMiniKQL {

namespace {

arrow::MemoryPool* GetArrowAllocatorForAllocation() {
    if (auto* pool = GetArrowAllocator(); pool) {
        return pool;
    }
    return IsDefaultAllocatorUsed() ? arrow::default_memory_pool() : nullptr;
}

void ValidateAllocatorApi(const TAllocatorApiV1* allocatorApi) {
#if MKQL_ALLOCATOR_MODE == MKQL_ALLOCATOR_MODE_NATIVE_ONLY
    MKQL_ENSURE(!allocatorApi, "This MiniKQL build only supports native allocation");
#elif MKQL_ALLOCATOR_MODE == MKQL_ALLOCATOR_MODE_API_ONLY
    MKQL_ENSURE(allocatorApi, "This MiniKQL build requires an allocator API");
#endif
    if (!allocatorApi) {
        return;
    }
    MKQL_ENSURE(allocatorApi->Version == 1, "Unsupported allocator API version: " << allocatorApi->Version);
    MKQL_ENSURE(allocatorApi->Size >= sizeof(TAllocatorApiV1), "Incomplete allocator API table");
    MKQL_ENSURE(allocatorApi->Allocate && allocatorApi->Free, "Allocator API requires allocation and free callbacks");
    MKQL_ENSURE(allocatorApi->Acquire && allocatorApi->Release, "Allocator API requires scope callbacks");
    MKQL_ENSURE(allocatorApi->OnException, "Allocator API requires exception callback");
}

// NOLINTNEXTLINE(modernize-avoid-c-arrays)
ui8 ZeroSizeObject alignas(ArrowAlignment)[0];

} // namespace

constexpr ui64 ArrowSizeForArena = (TAllocState::POOL_PAGE_SIZE >> 2);

Y_POD_THREAD(TAllocState*) TlsAllocState;

TAllocPageHeader TAllocState::EmptyPageHeader = {.Capacity = 0, .Offset = 0, .UseCount = 0, .Deallocated = 0, .MyAlloc = nullptr, .Link = nullptr};
TAllocState::TCurrentPages TAllocState::EmptyCurrentPages = {&TAllocState::EmptyPageHeader, &TAllocState::EmptyPageHeader};

template <bool TagLeft>
void TAllocState::TListEntryImpl<TagLeft>::Link(TListEntryImpl* root) noexcept {
    SetLeft(root);
    Right_ = root->Right_;
    Right_->SetLeft(this);
    root->Right_ = this;
}

template <bool TagLeft>
void TAllocState::TListEntryImpl<TagLeft>::Unlink() noexcept {
    auto* left = GetLeft();
    Right_->SetLeft(left);
    left->Right_ = Right_;
    Clear();
}

template class TAllocState::TListEntryImpl<false>;
template class TAllocState::TListEntryImpl<true>;

TAllocState::TAllocState(const TSourceLocation& location, const NKikimr::TAlignedPagePoolCounters& counters,
                         const TAllocatorApiV1* allocatorApi)
    : TAlignedPagePool(location, counters)
    , AllocatorApi((ValidateAllocatorApi(allocatorApi), allocatorApi ? *allocatorApi : TAllocatorApiV1{}))
#ifndef NDEBUG
    , DefaultMemInfo(MakeIntrusive<TMemoryUsageHolder>("default"))
#endif
    , CurrentPAllocList(&GlobalPAllocList)
{
#ifndef NDEBUG
    ActiveMemInfo.emplace(DefaultMemInfo.Get(), DefaultMemInfo);
#endif
    GetRoot()->InitLinks();
    OffloadedBlocksRoot.InitLinks();
    GlobalPAllocList.InitLinks();
    ArrowBlocksRoot.InitLinks();
}

void TAllocState::CleanupPAllocList(TPAllocListEntry* root) {
    for (auto curr = root->GetRight(); curr != root;) {
        auto next = curr->GetRight();
        auto size = ((TMkqlPAllocHeader*)curr)->Size;
        auto fullSize = size + sizeof(TMkqlPAllocHeader);
        MKQLFreeWithSize(curr, fullSize, EMemorySubPool::Default); // may free items from OffloadedBlocksRoot
        curr = next;
    }

    root->InitLinks();
}

void TAllocState::CleanupArrowList(TListEntry* root) {
    for (auto curr = root->GetRight(); curr != root;) {
        auto next = curr->GetRight();
        auto* header = (TMkqlArrowHeader*)curr;
        const auto fullSize = header->Size + sizeof(TMkqlArrowHeader);

        switch (header->Kind) {
            case EMkqlArrowPageKind::ArenaPage:
                // An arena page may still hold live buffers which outlived this allocator
                header->Entry.Clear();
                if (header->UseCount.load() == 0) {
                    NYql::NUdf::SanitizerMakeRegionInaccessible(header, sizeof(TMkqlArrowHeader));
                    ReleaseAlignedPage(header);
                }
                break;

            case EMkqlArrowPageKind::MkqlPoolBlock:
                ReleaseAlignedPage(header, fullSize);
                break;

            case EMkqlArrowPageKind::DefaultPoolBlock: {
                auto pool = GetArrowAllocatorForAllocation();
                Y_ABORT_UNLESS(pool);
                NYql::NUdf::SanitizerMakeRegionAccessible(header, fullSize);
                pool->Free(reinterpret_cast<uint8_t*>(header), static_cast<int64_t>(fullSize));
                break;
            }
        }

        curr = next;
    }

    root->InitLinks();
}

void TAllocState::KillAllBoxed() {
    {
        const auto root = GetRoot();
        for (auto next = root->GetRight(); next != root; next = root->GetLeft()) {
            next->Ref();
            next->~TBoxedValueLink();
        }

        GetRoot()->InitLinks();
    }

    {
        Y_ABORT_UNLESS(CurrentPAllocList == &GlobalPAllocList);
        CleanupPAllocList(&GlobalPAllocList);
    }

    {
        const auto root = &OffloadedBlocksRoot;
        for (auto curr = root->GetRight(); curr != root;) {
            auto next = curr->GetRight();
            free(curr);
            curr = next;
        }

        OffloadedBlocksRoot.InitLinks();
    }

    if (CurrentArrowPages) {
        MKQLArrowFree(CurrentArrowPages, 0);
        CurrentArrowPages = nullptr;
    }
    CleanupArrowList(&ArrowBlocksRoot);

#ifndef NDEBUG
    ActiveMemInfo.clear();
#endif
}

void TAllocState::InvalidateMemInfo() {
#ifndef NDEBUG
    for (auto& pair : ActiveMemInfo) {
        pair.first->CheckOnExit(false);
    }
#endif
}

Y_NO_SANITIZE("address") Y_NO_SANITIZE("memory")
size_t
TAllocState::GetDeallocatedInPages() const {
    size_t deallocated = 0;
    for (auto x : AllPages_) {
        auto currPage = (TAllocPageHeader*)x;
        if (currPage->UseCount) {
            deallocated += currPage->Deallocated;
        }
    }

    return deallocated;
}

void TAllocState::LockObject(::NKikimr::NUdf::TUnboxedValuePod value) {
    if (!UseRefLocking) {
        return;
    }

    void* obj;
    if (value.IsString()) {
        obj = value.AsStringRef().Data();
    } else if (value.IsBoxed()) {
        obj = value.AsBoxed().Get();
    } else {
        return;
    }

    auto [it, isNew] = LockedObjectsRefs.emplace(obj, TLockInfo{.OriginalRefs = 0, .Locks = 0});
    if (isNew) {
        it->second.OriginalRefs = value.LockRef();
    }

    ++it->second.Locks;
}

void TAllocState::UnlockObject(::NKikimr::NUdf::TUnboxedValuePod value) {
    if (!UseRefLocking) {
        return;
    }

    void* obj;
    if (value.IsString()) {
        obj = value.AsStringRef().Data();
    } else if (value.IsBoxed()) {
        obj = value.AsBoxed().Get();
    } else {
        return;
    }

    auto it = LockedObjectsRefs.find(obj);
    Y_ABORT_UNLESS(it != LockedObjectsRefs.end());
    if (--it->second.Locks == 0) {
        value.UnlockRef(it->second.OriginalRefs);
        LockedObjectsRefs.erase(it);
    }
}

void TScopedAlloc::Acquire() {
    if (MyState_.UsesAllocatorApi() && !AttachedCount_) {
        const auto& allocatorApi = MyState_.AllocatorApi;
        allocatorApi.Acquire(allocatorApi.Context);
    }
    if (UsesNativeParent_) {
        ++AttachedCount_;
        return;
    }
    if (!AttachedCount_) {
        if (PrevState_) {
            PgReleaseThreadContext(PrevState_->MainContext);
        }
        PrevState_ = TlsAllocState;
        TlsAllocState = &MyState_;
#ifndef MKQL_DISABLE_UDF_SERVICE_DISPATCH
        UdfSymbolsExchange_ = GetUdfServiceSymbolsExchange();
        PreviousUdfSymbols_ = UdfSymbolsExchange_(&GetUdfServiceSymbols());
#endif
        PgAcquireThreadContext(MyState_.MainContext);
    } else {
        Y_ABORT_UNLESS(TlsAllocState == &MyState_, "Mismatch allocator in thread");
    }
    ++AttachedCount_;
}

void TScopedAlloc::Release() {
    if (AttachedCount_ && --AttachedCount_ == 0) {
        if (UsesNativeParent_) {
            MyState_.AllocatorApi.Release(MyState_.AllocatorApi.Context);
            return;
        }
        Y_ABORT_UNLESS(TlsAllocState == &MyState_, "Mismatch allocator in thread");
        PgReleaseThreadContext(MyState_.MainContext);
        TlsAllocState = PrevState_;
        if (PrevState_) {
            PgAcquireThreadContext(PrevState_->MainContext);
        }
        PrevState_ = nullptr;
#ifndef MKQL_DISABLE_UDF_SERVICE_DISPATCH
        UdfSymbolsExchange_(PreviousUdfSymbols_);
        UdfSymbolsExchange_ = nullptr;
        PreviousUdfSymbols_ = nullptr;
#endif
        if (MyState_.UsesAllocatorApi()) {
            MyState_.AllocatorApi.Release(MyState_.AllocatorApi.Context);
        }
    }
}

void* MKQLAllocSlow(size_t sz, TAllocState* state, const EMemorySubPool mPool) {
    auto roundedSize = AlignUp(sz + sizeof(TAllocPageHeader), MKQL_ALIGNMENT);
    auto capacity = Max(ui64(TAlignedPagePool::POOL_PAGE_SIZE), roundedSize);
    auto currPage = (TAllocPageHeader*)state->GetBlock(capacity);
    NYql::NUdf::SanitizerMakeRegionAccessible(currPage, sizeof(TAllocPageHeader));
    currPage->Deallocated = 0;
    currPage->Capacity = capacity;
    currPage->Offset = roundedSize;

    auto& mPage = state->CurrentPages[(TMemorySubPoolIdx)mPool];
    auto newPageAvailable = capacity - roundedSize;
    auto curPageAvailable = mPage->Capacity - mPage->Offset;

    if (newPageAvailable > curPageAvailable) {
        mPage = currPage;
    }

    void* ret = (char*)currPage + sizeof(TAllocPageHeader);
    currPage->UseCount = 1;
    currPage->MyAlloc = state;
    currPage->Link = nullptr;
    return ret;
}

void MKQLFreeSlow(TAllocPageHeader* header, TAllocState* state, const EMemorySubPool mPool) noexcept {
    Y_DEBUG_ABORT_UNLESS(state);
    Y_DEBUG_ABORT_UNLESS(header->MyAlloc == state, "%s", (TStringBuilder() << "wrong allocator was used; "
                                                                              "allocated with: "
                                                                           << header->MyAlloc->GetDebugInfo() << " freed with: " << TlsAllocState->GetDebugInfo())
                                                             .data());
    state->ReturnBlock(header, header->Capacity);
    if (header == state->CurrentPages[(TMemorySubPoolIdx)mPool]) {
        state->CurrentPages[(TMemorySubPoolIdx)mPool] = &TAllocState::EmptyPageHeader;
    }
}

void* TPagedArena::AllocSlow(const size_t sz, const EMemorySubPool pagePool) {
    auto& currentPage = CurrentPages_[(TMemorySubPoolIdx)pagePool];
    auto prevLink = currentPage;
    auto roundedSize = AlignUp(sz + sizeof(TAllocPageHeader), MKQL_ALIGNMENT);
    auto capacity = Max(ui64(TAlignedPagePool::POOL_PAGE_SIZE), roundedSize);
    currentPage = (TAllocPageHeader*)PagePool_->GetBlock(capacity);
    NYql::NUdf::SanitizerMakeRegionAccessible(currentPage, sizeof(TAllocPageHeader));
    currentPage->Capacity = capacity;
    void* ret = (char*)currentPage + sizeof(TAllocPageHeader);
    currentPage->Offset = roundedSize;
    currentPage->UseCount = 0;
    currentPage->MyAlloc = PagePool_;
    currentPage->Link = prevLink;
    return ret;
}

void TPagedArena::Clear() noexcept {
    for (auto&& i : CurrentPages_) {
        auto current = i;
        while (current != &TAllocState::EmptyPageHeader) {
            auto next = current->Link;
            PagePool_->ReturnBlock(current, current->Capacity);
            current = next;
        }

        i = &TAllocState::EmptyPageHeader;
    }
}

namespace {

void* MKQLArrowAllocateOnArena(ui64 size) {
    Y_ENSURE(size);
    // If size is zero we can get in trouble: when `page->Offset == page->Size`.
    // The zero size leads to return `ptr` just after the current page.
    // Then getting start of page for such pointer returns next page - which may be unmapped or unrelevant to `ptr`.

    TAllocState* state = TlsAllocState;
    Y_ENSURE(state);

    auto alignedSize = AlignUp(size, ArrowAlignment);
    auto& page = state->CurrentArrowPages;
    if (Y_UNLIKELY(!page || page->Offset + alignedSize > page->Size)) {
        const auto pageSize = TAllocState::POOL_PAGE_SIZE;

        if (state->EnableArrowTracking) {
            state->OffloadAlloc(pageSize);
        }

        if (page) {
            // Switch the CurrentArrowPage in case something throws below
            MKQLArrowFree(std::exchange(page, nullptr), 0);
        }

        page = (TMkqlArrowHeader*)GetAlignedPage();
        NYql::NUdf::SanitizerMakeRegionAccessible(page, sizeof(TMkqlArrowHeader));
        page->Kind = EMkqlArrowPageKind::ArenaPage;
        page->Offset = 0;
        page->Size = pageSize - sizeof(TMkqlArrowHeader); // for consistency with CleanupArrowList()
        page->UseCount = 1;

        if (state->EnableArrowTracking) {
            page->Entry.Link(&state->ArrowBlocksRoot);
            Y_ENSURE(state->ArrowBuffers.insert(page).second);
        } else {
            page->Entry.Clear();
        }
    }

    void* ptr = (ui8*)page + page->Offset + sizeof(TMkqlArrowHeader);
    page->Offset += alignedSize;
    ++page->UseCount;

    Y_DEBUG_ABORT_UNLESS(TAllocState::GetPageStart(ptr) == page);

    return ptr;
}

void* MKQLArrowAllocateImpl(ui64 size) {
    if (Y_UNLIKELY(size == 0)) {
        return reinterpret_cast<void*>(ZeroSizeObject);
    }

    auto* pool = GetArrowAllocatorForAllocation();
    if (pool == nullptr) {
        if (size <= ArrowSizeForArena) {
            return MKQLArrowAllocateOnArena(size);
        }
    }

    TAllocState* state = TlsAllocState;
    Y_ENSURE(state);
    auto fullSize = size + sizeof(TMkqlArrowHeader);
    if (state->EnableArrowTracking) {
        state->OffloadAlloc(fullSize);
    }

    void* ptr;
    if (pool != nullptr) {
        uint8_t* res;
        if (!pool->Allocate(fullSize, &res).ok()) {
            // NOLINTNEXTLINE(hicpp-exception-baseclass)
            throw TMemoryLimitExceededException();
        }
        Y_ENSURE(res);
        ptr = res;
    } else {
        ptr = GetAlignedPage(fullSize);
    }

    auto* header = (TMkqlArrowHeader*)ptr;
    NYql::NUdf::SanitizerMakeRegionAccessible(header, sizeof(TMkqlArrowHeader));
    header->Kind = pool != nullptr ? EMkqlArrowPageKind::DefaultPoolBlock : EMkqlArrowPageKind::MkqlPoolBlock;
    header->Size = size;
    header->Offset = 0;
    header->UseCount = 0;

    if (state->EnableArrowTracking) {
        header->Entry.Link(&state->ArrowBlocksRoot);
        Y_ENSURE(state->ArrowBuffers.insert(header + 1).second);
    } else {
        header->Entry.Clear();
    }

    return header + 1;
}

void MKQLArrowFreeOnArena(const void* ptr) {
    auto* page = (TMkqlArrowHeader*)TAllocState::GetPageStart(ptr);
    Y_ENSURE(page->Kind == EMkqlArrowPageKind::ArenaPage, "Arrow buffer is freed with a wrong size");

    const auto prev = page->UseCount.fetch_sub(1);
    Y_ENSURE(prev > 0, "Extra release of an arrow arena page");
    if (prev == 1) {
        if (!page->Entry.IsUnlinked()) {
            TAllocState* state = TlsAllocState;
            Y_ENSURE(state);

            auto it = state->ArrowBuffers.find(page);
            Y_ENSURE(it != state->ArrowBuffers.end());
            state->ArrowBuffers.erase(it);
            state->OffloadFree(page->Size + sizeof(TMkqlArrowHeader));
            page->Entry.Unlink();
        }
        NYql::NUdf::SanitizerMakeRegionInaccessible(page, sizeof(TMkqlArrowHeader));
        ReleaseAlignedPage(page);
    }

    return;
}

void MKQLArrowFreeImpl(const void* mem, ui64 size) {
    if (Y_UNLIKELY(mem == reinterpret_cast<const void*>(ZeroSizeObject))) {
        Y_DEBUG_ABORT_UNLESS(size == 0);
        return;
    }

    if (GetArrowAllocator() == nullptr && !IsDefaultAllocatorUsed()) {
        if (size <= ArrowSizeForArena) {
            MKQLArrowFreeOnArena(mem);
            return;
        }
    }

    auto fullSize = size + sizeof(TMkqlArrowHeader);
    auto header = ((TMkqlArrowHeader*)mem) - 1;
    const bool fromDefaultPool = header->Kind == EMkqlArrowPageKind::DefaultPoolBlock;
    Y_ENSURE(fromDefaultPool || header->Kind == EMkqlArrowPageKind::MkqlPoolBlock, "Arrow buffer is freed with a wrong size");
    Y_ENSURE(size == header->Size);

    if (!header->Entry.IsUnlinked()) {
        TAllocState* state = TlsAllocState;
        Y_ENSURE(state);
        auto it = state->ArrowBuffers.find(mem);
        Y_ENSURE(it != state->ArrowBuffers.end());
        state->ArrowBuffers.erase(it);
        state->OffloadFree(fullSize);
        header->Entry.Unlink();
    }

    if (fromDefaultPool) {
        auto pool = GetArrowAllocatorForAllocation();
        Y_ABORT_UNLESS(pool);
        NYql::NUdf::SanitizerMakeRegionAccessible(reinterpret_cast<void*>(header), fullSize);
        pool->Free(reinterpret_cast<uint8_t*>(header), static_cast<int64_t>(fullSize));
        return;
    }

    ReleaseAlignedPage(header, fullSize);
}

} // namespace

void* MKQLArrowAllocate(ui64 size) {
    auto sizeWithRedzones = NYql::NUdf::GetSizeToAlloc(size);
    void* mem = MKQLArrowAllocateImpl(sizeWithRedzones);
    return NYql::NUdf::WrapPointerWithRedZones(mem, sizeWithRedzones);
}

void* MKQLArrowReallocate(const void* mem, ui64 prevSize, ui64 size) {
    auto res = MKQLArrowAllocate(size);
    memcpy(res, mem, Min(prevSize, size));
    MKQLArrowFree(mem, prevSize);
    return res;
}

void MKQLArrowFree(const void* mem, ui64 size) {
    mem = NYql::NUdf::UnwrapPointerWithRedZones(mem, size);
    auto sizeWithRedzones = NYql::NUdf::GetSizeToAlloc(size);
    MKQLArrowFreeImpl(mem, sizeWithRedzones);
}

void MKQLArrowUntrack(const void* mem) {
    // NOTE: we expect the `mem` size to be non-zero, unless it's an explicitly allocated zero size object.
    if (Y_UNLIKELY(mem == reinterpret_cast<const void*>(ZeroSizeObject))) {
        return;
    }

    mem = NYql::NUdf::GetOriginalAllocatedObject(mem);
    TAllocState* state = TlsAllocState;
    Y_ENSURE(state);
    if (!state->EnableArrowTracking) {
        return;
    }

    // NOTE: Check original pointer first and only then check for an arena page.
    // There is a special case of class `arrow::ImportedBuffer` which is used to transfer buffers across .so boundaries (i.e. UDFs),
    // this buffer shrinks original capacity and if it's too small it may wrongly choose the branch for arena page untracking.
    auto it = state->ArrowBuffers.find(mem);
    if (it == state->ArrowBuffers.end()) {
        if (GetArrowAllocator() == nullptr && !IsDefaultAllocatorUsed()) {
            auto* page = (TMkqlArrowHeader*)TAllocState::GetPageStart(mem);

            auto it = state->ArrowBuffers.find(page);
            if (it == state->ArrowBuffers.end()) {
                return;
            }

            Y_ENSURE(page->Kind == EMkqlArrowPageKind::ArenaPage);
            if (!page->Entry.IsUnlinked()) {
                page->Entry.Unlink(); // unlink page immediately so we don't accidentally free untracked memory within `TAllocState`
                state->ArrowBuffers.erase(it);
                state->OffloadFree(page->Size + sizeof(TMkqlArrowHeader));
            }
        }

        return;
    }

    // If original pointer is found among buffers then it's definitely a non-arena page,
    // because arena pages are stored by the page-start pointer.

    auto* header = ((TMkqlArrowHeader*)mem) - 1;
    Y_ENSURE(header->Kind != EMkqlArrowPageKind::ArenaPage);
    Y_ENSURE(header->UseCount == 0);
    if (!header->Entry.IsUnlinked()) {
        header->Entry.Unlink();
        auto fullSize = header->Size + sizeof(TMkqlArrowHeader);
        state->OffloadFree(fullSize);
        state->ArrowBuffers.erase(it);
    }
}

} // namespace NKikimr::NMiniKQL
