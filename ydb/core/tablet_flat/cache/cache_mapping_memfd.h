#pragma once

#include <sys/mman.h>

#include <util/system/madvise.h>

namespace NKikimr::NSharedCache::NMemfdMapping {

struct TRegion {
    void* Pointer = nullptr;
    size_t Size = 0;
};

inline TRegion MapSharedMemoryFile(int fd, size_t size) noexcept {
#if defined(_freebsd_)
    constexpr int flags = MAP_SHARED | MAP_NOCORE;
#else
    constexpr int flags = MAP_SHARED;
#endif
    void* pointer = mmap(nullptr, size, PROT_READ | PROT_WRITE, flags, fd, 0);
    return pointer == MAP_FAILED ? TRegion{} : TRegion{ pointer, size };
}

inline bool Unmap(TRegion region) noexcept {
    return munmap(region.Pointer, region.Size) == 0;
}

inline bool ExcludeFromCoreDump(TRegion region) noexcept {
#if defined(_linux_)
    try {
        MadviseExcludeFromCoreDump(region.Pointer, region.Size);
    } catch (...) {
        return false;
    }
#else
    // MAP_NOCORE already covers FreeBSD mappings
    Y_UNUSED(region);
#endif
    return true;
}

} // namespace NKikimr::NSharedCache::NMemfdMapping
