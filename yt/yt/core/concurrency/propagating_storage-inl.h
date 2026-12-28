#ifndef PROPAGATING_STORAGE_INL_H_
#error "Direct inclusion of this file is not allowed, include propagating_storage.h"
// For the sake of sane code completion.
#include "propagating_storage.h"
#endif

#include <library/cpp/yt/compact_containers/compact_vector.h>

#include <library/cpp/yt/memory/type_erasure.h>

#include <library/cpp/yt/misc/leaky_global.h>

#include <library/cpp/yt/system/fork_aware_spin_lock.h>

#include <memory>
#include <type_traits>
#include <utility>

namespace NYT::NConcurrency {

////////////////////////////////////////////////////////////////////////////////

namespace NDetail {

//! Internal storage backing TPropagatingStorage.
//! Defined here so that the read paths (Find, IsEmpty) can be inlined.
class TPropagatingStorageImpl
    : public TRefCounted
{
public:
    bool IsEmpty() const
    {
        return Data_.empty();
    }

    template <class T>
    bool Has() const
    {
        for (const auto& value : Data_) {
            if (value.Holds<T>()) {
                return true;
            }
        }
        return false;
    }

    template <class T>
    const T* Find() const
    {
        for (const auto& value : Data_) {
            if (value.Holds<T>()) {
                return std::addressof(value.AnyCast<T>());
            }
        }
        return nullptr;
    }

    template <class T>
    std::optional<TAnyObject<>> Exchange(TAnyObject<> value)
    {
        for (auto& current : Data_) {
            if (current.Holds<T>()) {
                return std::exchange(current, std::move(value));
            }
        }
        Data_.push_back(std::move(value));
        return std::nullopt;
    }

    TAnyObject<> Remove(ssize_t index)
    {
        auto valueIt = Data_.begin() + index;
        auto result = std::move(*valueIt);
        Data_.erase(valueIt);
        return result;
    }

    TIntrusivePtr<TPropagatingStorageImpl> Clone() const;

    DEFINE_SIGNAL_SIMPLE(void(), OnBeforeUninstall);
    DEFINE_SIGNAL_SIMPLE(void(), OnAfterInstall);

private:
    DECLARE_NEW_FRIEND()
    friend class NConcurrency::TPropagatingStorage;

    TCompactVector<TAnyObject<>, 8> Data_;

    TPropagatingStorageImpl() = default;

    // NB: TRefCounted's copy ctor is deleted (the new clone needs a fresh
    // refcount, not the source's), so this can't be |= default|. Members are
    // copied explicitly to match the pre-refactor behavior where
    // TPropagatingStorageImplBase's implicit copy ctor carried over both the
    // data map and the signal subscriber lists.
    TPropagatingStorageImpl(const TPropagatingStorageImpl& other)
        : OnBeforeUninstall_(other.OnBeforeUninstall_)
        , OnAfterInstall_(other.OnAfterInstall_)
        , Data_(other.Data_)
    { }

    template <class T>
    ssize_t FindIndex() const
    {
        for (ssize_t index = 0; index < std::ssize(Data_); ++index) {
            if (Data_[index].Holds<T>()) {
                return index;
            }
        }
        return -1;
    }
};

YT_DEFINE_LEAKY_GLOBAL(TFlsSlot<TPropagatingStorage>, PropagatingStorageSlot);
YT_DEFINE_LEAKY_GLOBAL(const TPropagatingStorage, EmptyPropagatingStorage);

class TPropagatingStorageManager
{
public:
    void InstallSwitchHandler(TPropagatingStorageGlobalSwitchHandler handler);

    //! Installs |newStorage| as the current fiber's propagating storage and
    //! returns the previously installed one.
    /*!
     *  |fls| is an in/out fiber-local-storage cache: if null on entry, this
     *  method calls GetCurrentFls() and writes the result back, so that
     *  subsequent calls within the same fiber (e.g. the restore in the guard's
     *  dtor) can skip the Y_NO_INLINE TLS lookup.
     */
    TPropagatingStorage SwitchPropagatingStorage(TPropagatingStorage newStorage, TFls*& cachedFls);

private:
    static constexpr int MaxSwitchHandlerCount_ = 16;
    std::atomic<int> SwitchHandlerCount_ = 0;
    std::array<TPropagatingStorageGlobalSwitchHandler, MaxSwitchHandlerCount_> SwitchHandlers_{};
    TForkAwareSpinLock SwitchHandlerLock_;

    void RunSwitchHandlers(
        const TPropagatingStorage& oldStorage,
        const TPropagatingStorage& newStorage,
        int count);
};

// NB: constinit ensures static (compile-time) initialization, avoiding both
// the per-call function-local-static guard check and any init-order fiasco.
inline constinit TPropagatingStorageManager PropagatingStorageManager;

} // namespace NDetail

inline TPropagatingStorage& CurrentPropagatingStorage()
{
    return *NDetail::PropagatingStorageSlot();
}

inline const TPropagatingStorage& GetCurrentPropagatingStorage()
{
    if (auto& slot = NDetail::PropagatingStorageSlot(); slot.IsInitialized()) {
        return *slot;
    } else {
        return NDetail::EmptyPropagatingStorage();
    }
}

////////////////////////////////////////////////////////////////////////////////

// [[gnu::used]] forces the compiler to emit an out-of-line copy of the
// otherwise-inlined body so that the GDB fiber printer
// (devtools/gdb/yt_fibers_printer.py) can resolve the symbol at runtime.
[[gnu::used]] inline bool TPropagatingStorage::IsNull() const
{
    return !Impl_;
}

inline bool TPropagatingStorage::IsEmpty() const
{
    return !Impl_ || Impl_->IsEmpty();
}

template <class T>
bool TPropagatingStorage::Has() const
{
    return Impl_ && Impl_->Has<T>();
}

template <class T>
const T& TPropagatingStorage::GetOrCrash() const
{
    const auto* result = Find<T>();
    YT_VERIFY(result);
    return *result;
}

template <class T>
const T* TPropagatingStorage::Find() const
{
    return Impl_ ? Impl_->Find<T>() : nullptr;
}

template <class T>
std::optional<T> TPropagatingStorage::Exchange(T value)
{
    auto erasedValue = TAnyObject<>(std::in_place_type<std::decay_t<T>>, std::move(value));
    EnsureUnique();
    auto result = Impl_->Exchange<T>(std::move(erasedValue));
    return result
        ? std::make_optional<T>(std::move(result->template AnyCast<T>()))
        : std::nullopt;
}

template <class T>
std::optional<T> TPropagatingStorage::Remove()
{
    if (!Impl_) {
        return std::nullopt;
    }
    auto index = Impl_->FindIndex<T>();
    if (index < 0) {
        return std::nullopt;
    }

    EnsureUnique();
    auto result = Impl_->Remove(index);
    return std::make_optional<T>(std::move(result.template AnyCast<T>()));
}

////////////////////////////////////////////////////////////////////////////////

Y_FORCE_INLINE TPropagatingStorageGuard::TPropagatingStorageGuard(TPropagatingStorage storage)
    : OldStorage_(NDetail::PropagatingStorageManager.SwitchPropagatingStorage(
        std::move(storage),
        CachedFls_))
{ }

Y_FORCE_INLINE TPropagatingStorageGuard::~TPropagatingStorageGuard()
{
    NDetail::PropagatingStorageManager.SwitchPropagatingStorage(
        std::move(OldStorage_),
        CachedFls_);
}

////////////////////////////////////////////////////////////////////////////////

template <class T>
TPropagatingValueGuard<T>::TPropagatingValueGuard(T value)
{
    auto& storage = CurrentPropagatingStorage();
    OldValue_ = storage.Exchange<T>(std::move(value));
}

template <class T>
TPropagatingValueGuard<T>::~TPropagatingValueGuard()
{
    auto& storage = CurrentPropagatingStorage();
    if (OldValue_) {
        storage.Exchange<T>(std::move(*OldValue_));
    } else {
        storage.Remove<T>();
    }
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT::NConcurrency
