#include "cache_mapping.h"

#include <util/system/align.h>
#include <util/system/filemap.h>
#include <util/system/info.h>
#include <util/system/madvise.h>

#include <utility>

namespace NKikimr::NSharedCache {

class TSpaceMapping::TImpl {
public:
    bool Allocate(size_t currentSize, size_t reservedSize, void*& pointer) noexcept {
        if (Allocation_.Ptr()
            || currentSize == 0
            || currentSize > reservedSize
            || !Allocation_.Alloc(reservedSize))
        {
            return false;
        }
        ReservedSize_ = reservedSize;
        BackingSize_ = AlignUp(currentSize, NSystemInfo::GetPageSize());
        PublishedBackingSize_ = BackingSize_;
        pointer = Allocation_.Ptr();
        return true;
    }

    bool Prepare(size_t targetSize, void*& pointer) noexcept {
        pointer = nullptr;
        if (targetSize == 0 || targetSize > ReservedSize_) {
            return false;
        }
        const size_t end = AlignUp(targetSize, NSystemInfo::GetPageSize());
        if (end > BackingSize_) {
            BackingSize_ = end;
        }
        pointer = Allocation_.Ptr();
        return true;
    }

    bool Cancel(size_t targetSize) noexcept {
        return targetSize == 0 || targetSize > ReservedSize_ || TrimBacking(PublishedBackingSize_);
    }

    void SetTestHook(TTestHook hook) noexcept {
        TestHook_ = hook;
    }

    void Publish() noexcept {
        PublishedBackingSize_ = BackingSize_;
    }

    bool NeedsRelease(size_t currentSize) const noexcept {
        return BackingSize_ > AlignUp(currentSize, NSystemInfo::GetPageSize());
    }

    void ReleaseRange(size_t currentSize, const void*& begin, size_t& size) const noexcept {
        const size_t beginOffset = AlignUp(currentSize, NSystemInfo::GetPageSize());
        begin = Allocation_.Begin() + beginOffset;
        size = BackingSize_ > beginOffset ? BackingSize_ - beginOffset : 0;
    }

    bool Release(size_t currentSize) noexcept {
        if (!TrimBacking(AlignUp(currentSize, NSystemInfo::GetPageSize()))) {
            return false;
        }
        PublishedBackingSize_ = BackingSize_;
        return true;
    }

private:
    bool TrimBacking(size_t begin) noexcept {
        if (begin >= BackingSize_) {
            return true;
        }
        if (!TestHook_.Run(ETestStep::DiscardTail)) {
            return false;
        }
        try {
            MadviseEvict(Allocation_.Begin() + begin, BackingSize_ - begin);
        } catch (...) {
            return false;
        }
        BackingSize_ = begin;
        return true;
    }

private:
    TTestHook TestHook_;
    TMappedAllocation Allocation_;
    size_t ReservedSize_ = 0;
    size_t BackingSize_ = 0;
    size_t PublishedBackingSize_ = 0;
};

TSpaceMapping::TSpaceMapping() noexcept = default;
TSpaceMapping::TSpaceMapping(TSpaceMapping&&) noexcept = default;
TSpaceMapping& TSpaceMapping::operator=(TSpaceMapping&&) noexcept = default;
TSpaceMapping::~TSpaceMapping() = default;

TSpaceMapping TSpaceMapping::Create(
    size_t currentSize,
    size_t reservedSize,
    void*& pointer,
    EAddressMode)
{
    pointer = nullptr;
    TSpaceMapping mapping;
    auto impl = MakeHolder<TImpl>();
    void* data = nullptr;
    if (impl->Allocate(currentSize, reservedSize, data)) {
        mapping.Impl_ = std::move(impl);
        pointer = data;
    }
    return mapping;
}

bool TSpaceMapping::PrepareResize(size_t targetSize, void*& pointer) noexcept {
    return Impl_->Prepare(targetSize, pointer);
}

bool TSpaceMapping::Cancel(void*& pointer, size_t targetSize) noexcept {
    if (!Impl_->Cancel(targetSize)) {
        return false;
    }
    pointer = nullptr;
    return true;
}

void TSpaceMapping::SetTestHook(TTestHook hook) noexcept {
    Impl_->SetTestHook(hook);
}

void TSpaceMapping::PublishResize(void*, size_t) noexcept {
    Impl_->Publish();
}

bool TSpaceMapping::NeedsRelease(void*, size_t, void*, size_t currentSize) const noexcept {
    return Impl_->NeedsRelease(currentSize);
}

void TSpaceMapping::ReleaseRange(
    void*,
    size_t,
    void*,
    size_t currentSize,
    const void*& begin,
    size_t& size) const noexcept
{
    Impl_->ReleaseRange(currentSize, begin, size);
}

bool TSpaceMapping::ReleaseRetired(void*& oldPointer, size_t, void*, size_t currentSize) noexcept {
    if (!Impl_->Release(currentSize)) {
        return false;
    }
    oldPointer = nullptr;
    return true;
}

} // namespace NKikimr::NSharedCache
