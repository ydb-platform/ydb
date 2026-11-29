#pragma once

#include <sys/mman.h>
#include <unistd.h>

#include <util/system/madvise.h>

#if defined(_linux_)
#include <sys/syscall.h>
#endif

namespace NKikimr::NSharedCache::NMemfdMapping {

inline int CreateMemoryFile() noexcept {
#if defined(_linux_)
#if defined(SYS_memfd_create)
#if defined(MFD_CLOEXEC)
    constexpr unsigned flags = MFD_CLOEXEC;
#else
    constexpr unsigned flags = 0x0001U;
#endif
    return static_cast<int>(syscall(SYS_memfd_create, "ydb-shared-cache", flags));
#else
    return -1;
#endif
#else
    return memfd_create("ydb-shared-cache", MFD_CLOEXEC);
#endif
}

inline void* MapSharedMemoryFile(int fd, size_t size) noexcept {
#if defined(_freebsd_)
    constexpr int flags = MAP_SHARED | MAP_NOCORE;
#else
    constexpr int flags = MAP_SHARED;
#endif
    return mmap(nullptr, size, PROT_READ | PROT_WRITE, flags, fd, 0);
}

inline bool ExcludeFromCoreDump(const void* pointer, size_t size) noexcept {
#if defined(_linux_)
    try {
        MadviseExcludeFromCoreDump(pointer, size);
    } catch (...) {
        return false;
    }
#else
    // MAP_NOCORE already covers FreeBSD mappings
    Y_UNUSED(pointer);
    Y_UNUSED(size);
#endif
    return true;
}

} // namespace NKikimr::NSharedCache::NMemfdMapping
