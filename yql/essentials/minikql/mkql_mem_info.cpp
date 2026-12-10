#include "mkql_mem_info.h"

#include <util/generic/yexception.h>
#include <util/system/env.h>
#include <util/generic/maybe.h>

#include <new>

namespace NKikimr::NMiniKQL {

void ValidateMemoryUsageApi(const TMemoryUsageApiV1& memoryUsageApi) {
    Y_ENSURE(memoryUsageApi.Version == 1 && memoryUsageApi.Size >= sizeof(memoryUsageApi), "Invalid memory usage API version or size");
    Y_ENSURE(memoryUsageApi.Take && memoryUsageApi.Return && memoryUsageApi.GetStats && memoryUsageApi.OnException,
             "Missing memory usage callback");
}

namespace {

bool TakeMemory(void* context, const void* memory, uint64_t size,
                const char* file, uint64_t fileSize, uint32_t line) noexcept {
    try {
#ifndef NDEBUG
        static_cast<TMemoryUsageHolder*>(context)->Take(memory, size, {TStringBuf(file, fileSize), static_cast<int>(line)});
#else
        Y_UNUSED(context, memory, size, file, fileSize, line);
#endif
        return true;
    } catch (const std::bad_alloc&) {
        return false;
    }
}

void ReturnMemory(void* context, const void* memory, uint64_t size) noexcept {
#ifndef NDEBUG
    static_cast<TMemoryUsageHolder*>(context)->Return(memory, size);
#else
    Y_UNUSED(context, memory, size);
#endif
}

TMemoryUsageStatsV1 GetMemoryStats(void* context) noexcept {
    const auto& info = *static_cast<TMemoryUsageHolder*>(context);
    return {.Allocated = info.GetAllocated(), .Freed = info.GetFreed(), .Peak = info.GetPeak()};
}

void MarkException(void* context) noexcept {
    static_cast<TMemoryUsageHolder*>(context)->CheckOnExit(false);
}

#if !defined(NDEBUG)
constexpr char COLLECT_STACK_TRACE_KEY[] = "YQL_MKQL_COLLECT_STACKTRACES_FOR_ALLOCATIONS";

bool ShouldCollectStackTracesForAllocations() {
    static bool Result = []() {
        auto collectEnvValue = TryGetEnv(TString(COLLECT_STACK_TRACE_KEY));
        return collectEnvValue.Defined();
    }();
    return Result;
}

TMemoryUsageHolder::TAllocatorLocation WrapLocation(TMkqlLocation location) {
    if (ShouldCollectStackTracesForAllocations()) {
        THolder<TBackTrace> bt(new TBackTrace());
        bt->Capture();
        return std::move(bt);
    }
    return location;
}

TString LocationToString(const THolder<TBackTrace>& backtrace) {
    return backtrace->PrintToString();
}

TString LocationToString(TMkqlLocation location) {
    return TStringBuilder() << location << ". For more detailed location use " << COLLECT_STACK_TRACE_KEY << " environment variable.";
}

TString LocationToString(const TMemoryUsageHolder::TAllocatorLocation& location) {
    return std::visit([](const auto& loc) { return LocationToString(loc); }, location);
}

#endif // !defined(NDEBUG)
} // namespace

TMemoryUsageHolder::TMemoryUsageHolder(const TStringBuf& title)
    : TMemoryUsageApiV1{.Context = this, .Take = &TakeMemory, .Return = &ReturnMemory, .GetStats = &GetMemoryStats, .OnException = &MarkException}
    , Title_(title)
    , Allocated_(0)
    , Freed_(0)
    , Peak_(0)
    , AllowMissing_(false)
    , CheckOnExit_(true)
{
}

TMemoryUsageHolder::~TMemoryUsageHolder() {
    if (CheckOnExit_ && !UncaughtException()) {
        VerifyDebug();
    }
}

TMemoryUsageApiV1& TMemoryUsageHolder::GetApi() {
    return *this;
}

#ifndef NDEBUG
void Take(const TMemoryUsageApiV1& memInfo, const void* memory, ui64 size, TMkqlLocation location) {
    if (!memInfo.Take(memInfo.Context, memory, size, location.File.data(), location.File.size(), location.Line)) {
        throw std::bad_alloc();
    }
}

void Return(const TMemoryUsageApiV1& memInfo, const void* memory, ui64 size) {
    memInfo.Return(memInfo.Context, memory, size);
}
#endif

void TMemoryUsageHolder::AllowMissing() {
    AllowMissing_ = true;
}

void TMemoryUsageHolder::CheckOnExit(bool check) {
    CheckOnExit_ = check;
}

#ifndef NDEBUG
void TMemoryUsageHolder::Take(const void* mem, ui64 size, TMkqlLocation location) {
    if (size == 0) {
        return;
    }
    if (AllowMissing_) {
        auto it = AllocationsMap_.find(mem);
        if (it != AllocationsMap_.end() && it->second.IsDeleted) {
            AllocationsMap_.erase(it);
        }
    }
    auto res = AllocationsMap_.emplace(mem, TAllocationInfo{.Size = size, .Location = WrapLocation(location), .IsDeleted = false});
    Y_DEBUG_ABORT_UNLESS(res.second, "Duplicate allocation at: %p, "
                                     "already allocated at: %s", mem, LocationToString(res.first->second.Location).c_str());
    Allocated_ += size;
    Peak_ = Max(Peak_, Allocated_ - Freed_);
    // Clog << Title_ << " take: " << size << " -> " << mem << " " << AllocationsMap_.size() << Endl;
}
#endif

#ifndef NDEBUG
void TMemoryUsageHolder::Return(const void* mem, ui64 size) {
    Freed_ += size;
    if (size == 0) {
        return;
    }
    // Clog << Title_ << " free: " << size << " -> " << mem << " " << AllocationsMap_.size() << Endl;
    auto it = AllocationsMap_.find(mem);
    if (AllowMissing_ && it == AllocationsMap_.end()) {
        return;
    }

    if (AllowMissing_) {
        Y_DEBUG_ABORT_UNLESS(!it->second.IsDeleted, "Double free at: %p", mem);
    } else {
        Y_DEBUG_ABORT_UNLESS(it != AllocationsMap_.end(), "Double free at: %p", mem);
    }

    Y_DEBUG_ABORT_UNLESS(size == it->second.Size, "Deallocating wrong size at: %p, allocated at: %s. Actual size: %zu, but expected size is: %zu",
                         mem, LocationToString(it->second.Location).c_str(), size, it->second.Size);
    if (AllowMissing_) {
        it->second.IsDeleted = true;
    } else {
        AllocationsMap_.erase(it);
    }
}
#endif

i64 TMemoryUsageHolder::GetUsage() const {
    return static_cast<i64>(Allocated_) - static_cast<i64>(Freed_);
}

ui64 TMemoryUsageHolder::GetAllocated() const {
    return Allocated_;
}
ui64 TMemoryUsageHolder::GetFreed() const {
    return Freed_;
}
ui64 TMemoryUsageHolder::GetPeak() const {
    return Peak_;
}

void TMemoryUsageHolder::PrintTo(IOutputStream& out) const {
    out << Title_ << TStringBuf(": usage=") << GetUsage()
        << TStringBuf(" (allocated=") << GetAllocated()
        << TStringBuf(", freed=") << GetFreed()
        << TStringBuf(", peak=") << GetPeak()
        << ')';
}

void TMemoryUsageHolder::VerifyDebug() const {
#ifndef NDEBUG
    size_t leakCount = 0;
    for (const auto& it : AllocationsMap_) {
        if (it.second.IsDeleted) {
            continue;
        }
        ++leakCount;
        Cerr << TStringBuf("Not freed ")
             << it.first << TStringBuf(" size: ") << it.second.Size
             << TStringBuf(", location: ") << LocationToString(it.second.Location)
             << Endl;
    }

    if (!AllowMissing_) {
        Y_DEBUG_ABORT_UNLESS(GetUsage() == 0,
                             "Allocated: %ld, Freed: %ld, Peak: %ld",
                             GetAllocated(), GetFreed(), GetPeak());
    }
    Y_DEBUG_ABORT_UNLESS(!leakCount, "Has no freed memory");
#endif
}

} // namespace NKikimr::NMiniKQL
