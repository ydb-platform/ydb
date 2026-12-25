#include "cache_mapping.h"
#include "cache_mapping_memfd.h"

#include <util/generic/vector.h>
#include <util/system/file.h>

#include <utility>

namespace NKikimr::NSharedCache {

class TSpaceMapping::TImpl {
public:
    explicit TImpl(EAddressMode addressMode)
        : StableAddress_(addressMode == EAddressMode::Stable)
    {}

    ~TImpl() {
        for (const auto& region : Views_) {
            NMemfdMapping::Unmap(region);
        }
    }

    bool Allocate(size_t currentSize, size_t reservedSize, void*& pointer) noexcept {
        if (CurrentPointer_ || currentSize == 0 || currentSize > reservedSize) {
            return false;
        }
        const int fd = memfd_create("ydb-shared-cache", MFD_CLOEXEC);
        if (fd < 0) {
            return false;
        }
        Backing_ = TFileHandle(fd);
        if (!ResizeBacking(currentSize)
            || !Map(StableAddress_ ? reservedSize : currentSize, pointer))
        {
            return false;
        }
        CurrentPointer_ = pointer;
        CurrentSize_ = currentSize;
        ReservedSize_ = reservedSize;
        PublishedBackingSize_ = BackingSize_;
        return true;
    }

    bool Prepare(size_t targetSize, void*& pointer) noexcept {
        pointer = nullptr;
        if (targetSize == 0 || targetSize > ReservedSize_) {
            return false;
        }
        if (targetSize == CurrentSize_) {
            pointer = CurrentPointer_;
            return true;
        }

        if (targetSize > BackingSize_ && !ResizeBacking(targetSize)) {
            return false;
        }
        if (StableAddress_) {
            pointer = CurrentPointer_;
            return true;
        }
        return Map(targetSize, pointer);
    }

    bool Cancel(void*& pointer, size_t targetSize) noexcept {
        if (targetSize == 0 || targetSize > ReservedSize_) {
            pointer = nullptr;
            return true;
        }
        if (StableAddress_) {
            Y_DEBUG_ABORT_UNLESS(!pointer || pointer == CurrentPointer_);
            pointer = nullptr;
        } else if (pointer == CurrentPointer_) {
            // Same-size preparation borrows the published mapping
            pointer = nullptr;
        } else if (pointer) {
            if (!Unmap(pointer)) {
                return false;
            }
            pointer = nullptr;
        }
        return BackingSize_ <= PublishedBackingSize_ || ResizeBacking(PublishedBackingSize_);
    }

    void SetTestHook(TTestHook hook) noexcept {
        TestHook_ = hook;
    }

    void Publish(void* pointer, size_t size) noexcept {
        Y_DEBUG_ABORT_UNLESS(pointer);
        CurrentPointer_ = pointer;
        CurrentSize_ = size;
        PublishedBackingSize_ = BackingSize_;
    }

    bool NeedsRelease(void* oldPointer, void* currentPointer, size_t currentSize) const noexcept {
        if (StableAddress_) {
            return BackingSize_ > currentSize;
        }
        return (oldPointer && oldPointer != currentPointer) || BackingSize_ > currentSize;
    }

    void ReleaseRange(
        void* oldPointer,
        size_t oldSize,
        void* currentPointer,
        size_t currentSize,
        const void*& begin,
        size_t& size) const noexcept
    {
        if (StableAddress_) {
            begin = static_cast<char*>(currentPointer) + currentSize;
            size = BackingSize_ > currentSize ? BackingSize_ - currentSize : 0;
            return;
        }
        if (oldPointer && oldPointer != currentPointer) {
            begin = oldPointer;
            size = oldSize;
        } else {
            begin = currentPointer;
            size = 0;
        }
    }

    bool Release(void*& oldPointer, void* currentPointer, size_t currentSize) noexcept {
        if (StableAddress_) {
            Y_DEBUG_ABORT_UNLESS(currentPointer == CurrentPointer_);
        } else if (!NeedsRelease(oldPointer, currentPointer, currentSize)) {
            oldPointer = nullptr;
        } else if (oldPointer && oldPointer != currentPointer) {
            if (!Unmap(oldPointer)) {
                return false;
            }
            oldPointer = nullptr;
        }
        if (BackingSize_ > currentSize && !ResizeBacking(currentSize)) {
            return false;
        }
        PublishedBackingSize_ = BackingSize_;
        return true;
    }

private:
    bool ResizeBacking(size_t size) noexcept {
        if (!TestHook_.Run(size > BackingSize_ ? ETestStep::GrowBacking : ETestStep::ShrinkBacking)
            || size > static_cast<size_t>(Max<i64>())
            || !Backing_.Resize(static_cast<i64>(size)))
        {
            return false;
        }
        BackingSize_ = size;
        return true;
    }

    bool Map(size_t size, void*& pointer) noexcept {
        // Reserve bookkeeping before mmap so every created alias remains discoverable
        try {
            Views_.reserve(Views_.size() + 1);
        } catch (...) {
            return false;
        }
        if (!TestHook_.Run(ETestStep::Map)) {
            return false;
        }
        const auto region = NMemfdMapping::MapSharedMemoryFile(Backing_, size);
        if (region.Size == 0) {
            return false;
        }
        Views_.push_back(region);
        pointer = region.Pointer;
        if (!TestHook_.Run(ETestStep::AfterMap)) {
            return false;
        }
        return NMemfdMapping::ExcludeFromCoreDump(region);
    }

    bool Unmap(void* pointer) noexcept {
        if (!TestHook_.Run(ETestStep::Unmap)) {
            return false;
        }
        for (auto it = Views_.begin(); it != Views_.end(); ++it) {
            if (it->Pointer == pointer) {
                if (!NMemfdMapping::Unmap(*it)) {
                    return false;
                }
                Views_.erase(it);
                return true;
            }
        }
        return false;
    }

private:
    TTestHook TestHook_;
    const bool StableAddress_;
    TFileHandle Backing_;
    void* CurrentPointer_ = nullptr;
    size_t CurrentSize_ = 0;
    size_t ReservedSize_ = 0;
    size_t BackingSize_ = 0;
    size_t PublishedBackingSize_ = 0;
    TVector<NMemfdMapping::TRegion> Views_;
};

TSpaceMapping::TSpaceMapping() noexcept = default;
TSpaceMapping::TSpaceMapping(TSpaceMapping&&) noexcept = default;
TSpaceMapping& TSpaceMapping::operator=(TSpaceMapping&&) noexcept = default;
TSpaceMapping::~TSpaceMapping() = default;

TSpaceMapping TSpaceMapping::Create(
    size_t currentSize,
    size_t reservedSize,
    void*& pointer,
    EAddressMode addressMode)
{
    pointer = nullptr;
    TSpaceMapping mapping;
    auto impl = MakeHolder<TImpl>(addressMode);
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
    return Impl_->Cancel(pointer, targetSize);
}

void TSpaceMapping::SetTestHook(TTestHook hook) noexcept {
    Impl_->SetTestHook(hook);
}

void TSpaceMapping::PublishResize(void* pointer, size_t size) noexcept {
    Impl_->Publish(pointer, size);
}

bool TSpaceMapping::NeedsRelease(void* oldPointer, size_t, void* currentPointer, size_t currentSize)
    const noexcept
{
    return Impl_->NeedsRelease(oldPointer, currentPointer, currentSize);
}

void TSpaceMapping::ReleaseRange(
    void* oldPointer,
    size_t oldSize,
    void* currentPointer,
    size_t currentSize,
    const void*& begin,
    size_t& size) const noexcept
{
    Impl_->ReleaseRange(oldPointer, oldSize, currentPointer, currentSize, begin, size);
}

bool TSpaceMapping::ReleaseRetired(
    void*& oldPointer,
    size_t,
    void* currentPointer,
    size_t currentSize) noexcept
{
    return Impl_->Release(oldPointer, currentPointer, currentSize);
}

} // namespace NKikimr::NSharedCache
