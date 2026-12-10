#pragma once

#include <util/generic/noncopyable.h>
#include <util/generic/ptr.h>

namespace NKikimr::NSharedCache {

class TSpaceMapping : TMoveOnly {
public:
    enum class EAddressMode {
        Default,
        Stable,
    };

    TSpaceMapping() noexcept;
    TSpaceMapping(TSpaceMapping&&) noexcept;
    TSpaceMapping& operator=(TSpaceMapping&&) noexcept;
    ~TSpaceMapping();

    explicit operator bool() const noexcept {
        return bool(Impl_);
    }

    // A failed creation returns an empty mapping and clears the output pointer
    static TSpaceMapping Create(
        size_t currentSize,
        size_t reservedSize,
        void*& pointer,
        EAddressMode addressMode = EAddressMode::Default);

    template <class T>
    static TSpaceMapping Create(
        size_t currentSize,
        size_t reservedSize,
        T*& pointer,
        EAddressMode addressMode = EAddressMode::Default);

    bool PrepareResize(size_t targetSize, void*& pointer) noexcept;

    template <class T>
    bool PrepareResize(size_t targetSize, T*& pointer) noexcept;

    // Preserves backing for published and retired views
    // A cleared candidate may still have backing cleanup to retry
    bool Cancel(void*& pointer, size_t targetSize) noexcept;

    template <class T>
    bool Cancel(T*& pointer, size_t targetSize) noexcept;
    void PublishResize(void* pointer, size_t size) noexcept;

    bool NeedsRelease(void* oldPointer, size_t oldSize, void* currentPointer, size_t currentSize)
        const noexcept;

    void ReleaseRange(
        void* oldPointer,
        size_t oldSize,
        void* currentPointer,
        size_t currentSize,
        const void*& begin,
        size_t& size) const noexcept;

    // Call PublishResize or complete Cancel successfully for any prepared resize before releasing retired backing
    bool ReleaseRetired(
        void*& oldPointer,
        size_t oldSize,
        void* currentPointer,
        size_t currentSize) noexcept;

private:
    friend class TSpaceMappingTestAccess;

    enum class ETestStep {
        GrowBacking,
        Map,
        AfterMap,
        Unmap,
        ShrinkBacking,
        DiscardTail,
    };

    struct TTestHook {
        void* Context = nullptr;
        bool (*Function)(void*, ETestStep) noexcept = nullptr;

        bool Run(ETestStep step) const noexcept {
            return !Function || Function(Context, step);
        }
    };

    void SetTestHook(TTestHook hook) noexcept;

    class TImpl;
    THolder<TImpl> Impl_;
};

// Inline implementations

template <class T>
inline TSpaceMapping TSpaceMapping::Create(
    size_t currentSize,
    size_t reservedSize,
    T*& pointer,
    EAddressMode addressMode)
{
    void* data = nullptr;
    auto mapping = Create(currentSize, reservedSize, data, addressMode);
    pointer = static_cast<T*>(data);
    return mapping;
}

template <class T>
inline bool TSpaceMapping::PrepareResize(size_t targetSize, T*& pointer) noexcept {
    void* data = nullptr;
    const bool prepared = PrepareResize(targetSize, data);
    pointer = static_cast<T*>(data);
    return prepared;
}

template <class T>
inline bool TSpaceMapping::Cancel(T*& pointer, size_t targetSize) noexcept {
    void* data = pointer;
    const bool cancelled = Cancel(data, targetSize);
    pointer = static_cast<T*>(data);
    return cancelled;
}

} // namespace NKikimr::NSharedCache
