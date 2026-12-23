#pragma once

#include <yql/essentials/public/mkql_alloc/memory_usage_api.h>

#include <util/stream/output.h>
#include <util/string/builder.h>
#include <util/system/src_location.h>

#include <unordered_map>

#ifndef NDEBUG

namespace NKikimr::NMiniKQL {

using TMkqlLocation = TSourceLocation;

} // namespace NKikimr::NMiniKQL

    #define __MKQL_LOCATION__ __LOCATION__
    #define MKQL_MEM_TAKE3(MemInfo, Mem, Size) \
        ::NKikimr::NMiniKQL::Take(MemInfo, (Mem), (Size), __MKQL_LOCATION__)
    #define MKQL_MEM_TAKE4(MemInfo, Mem, Size, Location) \
        ::NKikimr::NMiniKQL::Take(MemInfo, (Mem), (Size), Location)
    #define MKQL_MEM_RETURN(MemInfo, Mem, Size) \
        ::NKikimr::NMiniKQL::Return(MemInfo, (Mem), (Size))
#else

namespace NKikimr::NMiniKQL {

using TMkqlLocation = int;

} // namespace NKikimr::NMiniKQL

    #define __MKQL_LOCATION__ 0
    #define MKQL_MEM_TAKE3(MemInfo, Mem, Size) \
        Y_UNUSED(MemInfo);                     \
        Y_UNUSED(Mem);                         \
        Y_UNUSED(Size);
    #define MKQL_MEM_TAKE4(MemInfo, Mem, Size, Location) \
        Y_UNUSED(MemInfo);                               \
        Y_UNUSED(Mem);                                   \
        Y_UNUSED(Size);                                  \
        Y_UNUSED(Location);
    #define MKQL_MEM_RETURN(MemInfo, Mem, Size) \
        Y_UNUSED(MemInfo);                      \
        Y_UNUSED(Mem);                          \
        Y_UNUSED(Size);
#endif

#define GET_MKQL_MEM_TAKE(_1, _2, _3, _4, IMPL, ...) IMPL
#define MKQL_MEM_TAKE(...) Y_PASS_VA_ARGS(GET_MKQL_MEM_TAKE(__VA_ARGS__, MKQL_MEM_TAKE4, MKQL_MEM_TAKE3)(__VA_ARGS__))

namespace NKikimr::NMiniKQL {

void ValidateMemoryUsageApi(const TMemoryUsageApiV1& memoryUsageApi);

class TMemoryUsageHolder: public TThrRefBase, public TMemoryUsageApiV1 {
public:
#if !defined(NDEBUG)
    using TAllocatorLocation = std::variant<TMkqlLocation, THolder<TBackTrace>>;

    struct TAllocationInfo {
        ui64 Size;
        TAllocatorLocation Location;
        bool IsDeleted;
    };
#endif // NDEBUG

    explicit TMemoryUsageHolder(const TStringBuf& title);
    TMemoryUsageHolder(const TMemoryUsageHolder&) = delete;
    ~TMemoryUsageHolder() override;

    TMemoryUsageApiV1& GetApi();

    void AllowMissing();
    void CheckOnExit(bool check);

#ifndef NDEBUG
    void Take(const void* mem, ui64 size, TMkqlLocation location);
#endif

#ifndef NDEBUG
    void Return(const void* mem, ui64 size);
#endif

    i64 GetUsage() const;

    ui64 GetAllocated() const;
    ui64 GetFreed() const;
    ui64 GetPeak() const;

    void PrintTo(IOutputStream& out) const;

    void VerifyDebug() const;

private:
    const TString Title_;
    ui64 Allocated_;
    ui64 Freed_;
    ui64 Peak_;
    bool AllowMissing_;
    bool CheckOnExit_;

#ifndef NDEBUG
    std::unordered_map<const void*, TAllocationInfo> AllocationsMap_;
#endif
};

#ifndef NDEBUG
void Take(const TMemoryUsageApiV1& memInfo, const void* mem, ui64 size, TMkqlLocation location);
void Return(const TMemoryUsageApiV1& memInfo, const void* mem, ui64 size);

inline void Take(const TMemoryUsageApiV1* memInfo, const void* mem, ui64 size, TMkqlLocation location) {
    Take(*memInfo, mem, size, location);
}

inline void Return(const TMemoryUsageApiV1* memInfo, const void* mem, ui64 size) {
    Return(*memInfo, mem, size);
}

#endif

} // namespace NKikimr::NMiniKQL

template <>
inline void Out<NKikimr::NMiniKQL::TMemoryUsageHolder>(
    IOutputStream& out,
    const NKikimr::NMiniKQL::TMemoryUsageHolder& value)
{
    value.PrintTo(out);
}
