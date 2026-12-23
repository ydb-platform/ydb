#ifndef FUTURE_INL_H_
#error "Direct inclusion of this file is not allowed, include future.h"
// For the sake of sane code completion.
#include "future.h"
#endif

#include "bind.h"
#include "cancelation_token.h"
#include "invoker_util.h"

#include <yt/yt/core/concurrency/delayed_executor.h>
#include <yt/yt/core/concurrency/thread_affinity.h>
#include <yt/yt/core/concurrency/context_switch.h>

#include <library/cpp/yt/cpu_clock/clock.h>

#include <library/cpp/yt/system/event_count.h>
#include <library/cpp/yt/system/spin_lock.h>

#include <library/cpp/yt/compact_containers/compact_vector.h>

#include <library/cpp/yt/containers/slot_map.h>

#include <algorithm>
#include <atomic>
#include <type_traits>

namespace NYT {

////////////////////////////////////////////////////////////////////////////////

namespace NConcurrency {

// Forward declaration from scheduler_api.h
TCallback<void(const TError&)> GetCurrentFiberCanceler();

//! Thrown when a fiber is being terminated by an external event.
class TFiberCanceledException
{ };

} // namespace NConcurrency

// Forward declaration from invoker_util.h.
const IInvokerPtr& GetSyncInvoker();

namespace NDetail {

////////////////////////////////////////////////////////////////////////////////

template <class F, class... As>
auto RunFutureHandler(F&& functor, As&&... args) noexcept -> decltype(functor(std::forward<As>(args)...))
{
#ifndef NDEBUG
    std::optional<NConcurrency::TForbidContextSwitchGuard> guard;
    if (IsContextSwitchInFutureHandlerForbidden()) {
        guard.emplace();
    }
#endif
    return functor(std::forward<As>(args)...);
}

inline TError WrapIntoCancelationError(const TError& error)
{
    // Cancel may be passed an OK error.
    return TError(NYT::EErrorCode::Canceled, "Operation canceled")
        .WithIf(!error.IsOK(), error);
}

inline TError TryExtractCancelationError()
{
    const auto& currentToken = GetCurrentCancelationToken();

    if (IsCancelationRequested(currentToken)) {
        // NB(arkady-e1ppa): This clown fiesta is present because some external
        // users managed to both hardcode "Promise abandoned" error message
        // as the retriable one (or expected in tests) and
        // rely on their cancelation error to never be wrapped
        // into anything with a different error code.
        const auto& tokenError = GetCancelationError(currentToken);
        return TError(tokenError.GetCode(), "Promise abandoned")
            .WithIf(!tokenError.IsOK(), tokenError);
    }

    return TError(NYT::EErrorCode::Canceled, "Promise abandoned");
}

////////////////////////////////////////////////////////////////////////////////

// Future callback cookies are partitioned into two ranges so that a single
// cookie identifies which handler list owns it: void-result handlers occupy
// [VoidResultHandlerCookieBase, ...Base + Span), typed-result handlers occupy
// [ResultHandlerCookieBase, ...Base + Span).
constexpr ui32 VoidResultHandlerCookieBase = 0;
constexpr ui32 ResultHandlerCookieBase = 1u << 30;
constexpr ui32 FutureCallbackCookieSpan = 1u << 30;

template <class T>
using TFutureCallbackVector = TCompactVector<T, 2>;

template <class T>
using TFutureCallbackMap = TSlotMap<T, TFutureCallbackVector>;

////////////////////////////////////////////////////////////////////////////////

class TCancelableStateBase
    : public TRefCountedBase
{
public:
    explicit constexpr TCancelableStateBase(TOKFutureTag)
        : WellKnown_(true)
        , CancelableRefCount_(-1)
    { }

    explicit TCancelableStateBase(int cancelableRefCount)
        : WellKnown_(false)
        , CancelableRefCount_(cancelableRefCount)
    { }

    ~TCancelableStateBase() noexcept override = default;

    virtual bool Cancel(const TError& error) noexcept = 0;

    void RefCancelable()
    {
        if (WellKnown_) {
            return;
        }
        auto oldCount = CancelableRefCount_++;
        YT_ASSERT(oldCount > 0);
    }

    void UnrefCancelable()
    {
        if (WellKnown_) {
            return;
        }
        auto oldCount = CancelableRefCount_--;
        YT_ASSERT(oldCount > 0);
        if (oldCount == 1) {
            DestroyRefCounted();
        }
    }

protected:
    const bool WellKnown_;

    //! Number of cancelables plus one if FutureRefCount_ > 0.
    std::atomic<int> CancelableRefCount_;

    template <class T>
    static void DestroyRefCountedImpl(T* obj)
    {
        // No virtual call when T is final.
        obj->~T();
#ifdef _win_
        ::_aligned_free(obj);
#else
        ::free(obj);
#endif
    }
};

Y_FORCE_INLINE void Ref(TCancelableStateBase* state)
{
    state->RefCancelable();
}

Y_FORCE_INLINE void Unref(TCancelableStateBase* state)
{
    state->UnrefCancelable();
}

////////////////////////////////////////////////////////////////////////////////

template <>
class TFutureState<void>
    : public TCancelableStateBase
{
public:
    using TVoidResultHandler = TCallback<void(const TError&)>;
    using TVoidResultHandlers = TFutureCallbackMap<TVoidResultHandler>;

    using TUniqueVoidResultHandler = TCallback<void(TError&&)>;

    using TCancelHandler = TCallback<void(const TError&)>;
    using TCancelHandlers = TCompactVector<TCancelHandler, 2>;

    void RefFuture()
    {
        if (WellKnown_) {
            return;
        }
        auto oldCount = FutureRefCount_++;
        YT_ASSERT(oldCount > 0);
    }

    bool TryRefFuture()
    {
        if (WellKnown_) {
            return true;
        }
        auto oldCount = FutureRefCount_.load();
        while (true) {
            if (oldCount == 0) {
                return false;
            }
            auto newCount = oldCount + 1;
            if (FutureRefCount_.compare_exchange_weak(oldCount, newCount)) {
                return true;
            }
        }
    }

    void UnrefFuture()
    {
        if (WellKnown_) {
            return;
        }
        auto oldCount = FutureRefCount_--;
        YT_ASSERT(oldCount > 0);
        if (oldCount == 1) {
            OnLastFutureRefLost();
        }
    }

    void RefPromise()
    {
        YT_ASSERT(!WellKnown_);
        auto oldCount = PromiseRefCount_++;
        YT_ASSERT(oldCount > 0 && FutureRefCount_ > 0);
    }

    void UnrefPromise()
    {
        YT_ASSERT(!WellKnown_);
        auto oldCount = PromiseRefCount_--;
        YT_ASSERT(oldCount > 0);
        if (oldCount == 1) {
            OnLastPromiseRefLost();
        }
    }

    const TError& Get() const
    {
        WaitUntilSet();
        return ResultError_;
    }

    TError GetUnique()
    {
        return Get();
    }

    std::optional<TError> TryGet() const
    {
        if (!CheckIfSet()) {
            return std::nullopt;
        }
        return ResultError_;
    }

    std::optional<TError> TryGetUnique()
    {
        return TryGet();
    }

    void Set(const TError& error)
    {
        DoTrySet<true>(error, Guard(SpinLock_));
    }

    bool TrySet(const TError& error)
    {
        // Fast path.
        if (Set_) {
            return false;
        }

        // Slow path.
        return DoTrySet<false>(error, Guard(SpinLock_));
    }

    TFutureCallbackCookie Subscribe(TVoidResultHandler handler);
    TFutureCallbackCookie SubscribeUnique(TUniqueVoidResultHandler handler);

    void Unsubscribe(TFutureCallbackCookie cookie);

    TCancelable AsCancelable()
    {
        return TCancelable(this);
    }

    bool Cancel(const TError& error) noexcept override;

    bool OnCanceled(TCancelHandler handler);

    bool IsSet() const
    {
        return Set_ || AbandonedUnset_;
    }

    bool IsSetOK() const
    {
        return Set_ && ResultError_.IsOK();
    }

    bool IsCanceled() const
    {
        return Canceled_;
    }

    // Only safe to call after IsCanceled returned |true|.
    const TError& GetCancelationError() const
    {
        return CancelationError_;
    }

    bool BlockingWait(TDuration timeout) const;
    bool BlockingWait(TInstant deadline) const;

protected:
    //! Number of promises.
    std::atomic<int> PromiseRefCount_;
    //! Number of futures plus one if PromiseRefCount_ > 0.
    std::atomic<int> FutureRefCount_;

    //! Protects the following section of members.
    YT_DECLARE_SPIN_LOCK(TSpinLock, SpinLock_);
    std::atomic<bool> Canceled_ = false;
    std::atomic<bool> Set_;
    std::atomic<bool> AbandonedUnset_ = false;
    bool HasHandlers_ = false;
    TError CancelationError_;
    TError ResultError_;
    TVoidResultHandlers VoidResultHandlers_;
    TCancelHandlers CancelHandlers_;
    mutable std::unique_ptr<TEvent> ReadyEvent_;

    explicit constexpr TFutureState(TOKFutureTag)
        : TCancelableStateBase(TOKFutureTag())
        , PromiseRefCount_(-1)
        , FutureRefCount_(-1)
        , Set_(true)
    { }

    TFutureState(int promiseRefCount, int futureRefCount, int cancelableRefCount)
        : TCancelableStateBase(cancelableRefCount)
        , PromiseRefCount_(promiseRefCount)
        , FutureRefCount_(futureRefCount)
        , Set_(false)
    { }

    TFutureState(int promiseRefCount, int futureRefCount, int cancelableRefCount, TError&& error)
        : TCancelableStateBase(cancelableRefCount)
        , PromiseRefCount_(promiseRefCount)
        , FutureRefCount_(futureRefCount)
        , Set_(true)
        , ResultError_(std::move(error))
    { }

    void InstallAbandonedError();
    void InstallAbandonedError() const;

    virtual void ResetResult();
    virtual void SetResultError(const TError& error);
    virtual bool TrySetError(const TError& error);
    virtual void SetErrorGuarded(const TError& error, TGuard<TSpinLock>&& guard);

    template <bool MustSet, class F>
    bool DoRunSetter(F setter, TGuard<TSpinLock>&& guard)
    {
        YT_ASSERT_SPINLOCK_AFFINITY(*guard.GetMutex());
        YT_ASSERT(!AbandonedUnset_);
        if (MustSet && !Canceled_) {
            YT_VERIFY(!Set_);
        } else if (Set_) {
            return false;
        }
        RunFutureHandler(setter);
        Set_ = true;

        bool canceled = Canceled_;
        TEvent* readyEvent = ReadyEvent_.get();

        guard.Release();

        if (readyEvent) {
            readyEvent->NotifyAll();
        }

        if (!canceled) {
            CancelHandlers_.clear();
        }

        VoidResultHandlers_.ExtractAll([&] (const TVoidResultHandler& handler) {
            RunFutureHandler(handler, ResultError_);
        });

        return true;
    }

    template <bool MustSet>
    bool DoTrySet(const TError& error, TGuard<TSpinLock>&& guard)
    {
        // Calling subscribers may release the last reference to this.
        TIntrusivePtr<TFutureState<void>> this_(this);

        return DoRunSetter<MustSet>(
            [&] {
                SetResultError(error);
            },
            std::move(guard));
    }

    virtual bool DoUnsubscribe(TFutureCallbackCookie cookie, TGuard<TSpinLock>* guard);

    void WaitUntilSet() const;
    bool CheckIfSet() const;

    static TFutureCallbackCookie EncodeFutureCallbackCookie(TSlotMapIndex index, ui32 base)
    {
        auto offset = static_cast<ui32>(index.Underlying());
        YT_ASSERT(offset < FutureCallbackCookieSpan);
        return TFutureCallbackCookie(base + offset);
    }

    static TSlotMapIndex TryDecodeFutureCallbackCookie(TFutureCallbackCookie cookie, ui32 base)
    {
        // NB: Unsigned wraparound also rejects cookies below #base.
        auto offset = cookie.Underlying() - base;
        if (offset >= FutureCallbackCookieSpan) {
            return InvalidSlotMapIndex;
        }
        return TSlotMapIndex(offset);
    }

    // Extracts a handler from #map by #cookie, releasing #guard before the handler
    // is destroyed. Returns |false| if #cookie does not belong to #map's range.
    template <class T>
    static bool TryUnsubscribe(
        TFutureCallbackMap<T>* map,
        TFutureCallbackCookie cookie,
        ui32 base,
        TGuard<TSpinLock>* guard)
    {
        auto index = TryDecodeFutureCallbackCookie(cookie, base);
        if (index == InvalidSlotMapIndex) {
            return false;
        }
        auto handler = map->Extract(index);
        // Make sure handler is not being destroyed under spinlock.
        guard->Release();
        return true;
    }

private:
    void OnLastFutureRefLost();
    void OnLastPromiseRefLost();
};

////////////////////////////////////////////////////////////////////////////////

template <class T>
class TFutureState
    : public TFutureState<void>
{
public:
    using TResultHandler = TCallback<void(const TErrorOr<T>&)>;
    using TResultHandlers = TFutureCallbackMap<TResultHandler>;

    using TUniqueResultHandler = TCallback<void(TErrorOr<T>&&)>;

private:
    std::optional<TErrorOr<T>> Result_;
    TResultHandlers ResultHandlers_;
    TUniqueResultHandler UniqueResultHandler_;

#ifndef NDEBUG
    static constexpr ui8 GetInvokedFlag = 0x1;
    static constexpr ui8 GetUniqueInvokedFlag = 0x2;
    mutable std::atomic<ui8> ResultFlags_;
#endif

    void BeforeGetResult() const
    {
#ifndef NDEBUG
        auto prevFlags = ResultFlags_.fetch_or(GetInvokedFlag);
        // Check that no GetUnique calls were previously made.
        YT_ASSERT((prevFlags & GetUniqueInvokedFlag) == 0);
#endif
    }

    void BeforeGetUniqueResult() const
    {
#ifndef NDEBUG
        auto prevFlags = ResultFlags_.fetch_or(GetUniqueInvokedFlag);
        // Check that no Get or GetUnique calls were previously made.
        YT_ASSERT(prevFlags == 0);
#endif
    }

    template <bool MustSet, class U>
    bool DoTrySet(U&& value, TGuard<TSpinLock>&& guard) noexcept
    {
        // Calling subscribers may release the last reference to this.
        TIntrusivePtr<TFutureState<void>> this_(this);

        if (!DoRunSetter<MustSet>(
            [&] {
                Result_.emplace(std::forward<U>(value));
                if (!Result_->IsOK()) {
                    ResultError_ = *Result_;
                }
            },
            std::move(guard)))
        {
            return false;
        }

        // It is possible that the result has already been moved out by, e.g., GetUnique.
        // Hence GetResult must only be called when we actually have handlers to invoke.
        if (!ResultHandlers_.IsEmpty()) {
            const auto& result = GetResult();
            ResultHandlers_.ExtractAll([&] (const TResultHandler& handler) {
                RunFutureHandler(handler, result);
            });
        }

        if (UniqueResultHandler_) {
            RunFutureHandler(UniqueResultHandler_, GetUniqueResult());
            UniqueResultHandler_ = {};
        }

        return true;
    }


    const TErrorOr<T>& GetResult() const
    {
        BeforeGetResult();
        YT_ASSERT(Result_);
        return *Result_;
    }

    const std::optional<TErrorOr<T>>& GetOptionalResult() const
    {
        BeforeGetResult();
        return Result_;
    }

    TErrorOr<T> GetUniqueResult()
    {
        BeforeGetUniqueResult();
        return std::move(*Result_);
    }


    bool TrySetError(const TError& error) override
    {
        return TrySet(error);
    }

    void SetErrorGuarded(const TError& error, TGuard<TSpinLock>&& guard) override
    {
        DoTrySet<true>(error, std::move(guard));
    }

    void ResetResult() override
    {
        Result_.reset();
    }

    void SetResultError(const TError& error) override
    {
        YT_ASSERT_SPINLOCK_AFFINITY(SpinLock_);
        TFutureState<void>::SetResultError(error);
        Result_.emplace(error);
    }

    bool DoUnsubscribe(TFutureCallbackCookie cookie, TGuard<TSpinLock>* guard) override
    {
        YT_ASSERT_SPINLOCK_AFFINITY(SpinLock_);
        return
            TryUnsubscribe(&ResultHandlers_, cookie, ResultHandlerCookieBase, guard) ||
            TFutureState<void>::DoUnsubscribe(cookie, guard);
    }

protected:
    using TFutureState<void>::TFutureState;

    TFutureState(int promiseRefCount, int futureRefCount, int cancelableRefCount, TErrorOr<T>&& value)
        : TFutureState<void>(promiseRefCount, futureRefCount, cancelableRefCount, TError(static_cast<const TError&>(value)))
        , Result_(std::move(value))
    { }

    TFutureState(int promiseRefCount, int futureRefCount, int cancelableRefCount, T&& value)
        : TFutureState<void>(promiseRefCount, futureRefCount, cancelableRefCount, TError())
        , Result_(std::move(value))
    { }

public:
    const TErrorOr<T>& Get() const
    {
        WaitUntilSet();
        return GetResult();
    }

    TErrorOr<T> GetUnique()
    {
        // Fast path.
        if (Set_) {
            return GetUniqueResult();
        }

        // Slow path.
        {
            auto guard = Guard(SpinLock_);
            InstallAbandonedError();
            if (Set_) {
                return GetUniqueResult();
            }
            if (!ReadyEvent_) {
                ReadyEvent_.reset(new TEvent());
            }
        }

        ReadyEvent_->Wait();

        return GetUniqueResult();
    }

    std::optional<TErrorOr<T>> TryGet() const
    {
        if (!CheckIfSet()) {
            return std::nullopt;
        }
        return GetOptionalResult();
    }

    std::optional<TErrorOr<T>> TryGetUnique()
    {
        if (!CheckIfSet()) {
            return std::nullopt;
        }
        return GetUniqueResult();
    }

    template <class U>
    void Set(U&& value)
    {
        DoTrySet<true>(std::forward<U>(value), Guard(SpinLock_));
    }

    template <class U>
    bool TrySet(U&& value)
    {
        // Fast path.
        if (Set_) {
            return false;
        }

        // Slow path.
        return DoTrySet<false>(std::forward<U>(value), Guard(SpinLock_));
    }

    TFutureCallbackCookie Subscribe(TResultHandler handler)
    {
        // Fast path.
        if (Set_) {
            RunFutureHandler(handler, GetResult());
            return NullFutureCallbackCookie;
        }

        // Slow path.
        {
            auto guard = Guard(SpinLock_);
            InstallAbandonedError();
            if (Set_) {
                guard.Release();
                RunFutureHandler(handler, GetResult());
                return NullFutureCallbackCookie;
            } else {
                HasHandlers_ = true;
                return EncodeFutureCallbackCookie(ResultHandlers_.Insert(std::move(handler)), ResultHandlerCookieBase);
            }
        }
    }

    void SubscribeUnique(TUniqueResultHandler handler)
    {
        // Fast path.
        if (Set_) {
            RunFutureHandler(handler, GetUniqueResult());
            return;
        }

        // Slow path.
        {
            auto guard = Guard(SpinLock_);
            InstallAbandonedError();
            if (Set_) {
                guard.Release();
                RunFutureHandler(handler, GetUniqueResult());
            } else {
                YT_ASSERT(!UniqueResultHandler_);
                YT_ASSERT(ResultHandlers_.IsEmpty());
                UniqueResultHandler_ = std::move(handler);
                HasHandlers_ = true;
            }
        }
    }
};

template <class T>
Y_FORCE_INLINE void Ref(TFutureState<T>* state)
{
    state->RefFuture();
}

template <class T>
Y_FORCE_INLINE void Unref(TFutureState<T>* state)
{
    state->UnrefFuture();
}

////////////////////////////////////////////////////////////////////////////////

template <class T>
class TPromiseState
    : public TFutureState<T>
{
public:
    using TFutureState<T>::TFutureState;
};

template <class T>
Y_FORCE_INLINE void Ref(TPromiseState<T>* state)
{
    state->RefPromise();
}

template <class T>
Y_FORCE_INLINE void Unref(TPromiseState<T>* state)
{
    state->UnrefPromise();
}

////////////////////////////////////////////////////////////////////////////////

template <class T, class S>
struct TPromiseSetter;

template <class T, class F>
void InterceptExceptions(const TPromise<T>& promise, const F& func)
{
    try {
        auto guard = MakeFutureCurrentTokenGuard(promise.Impl_.Get());
        func();
    } catch (const TErrorException& ex) {
        // Create error explicitly from exception so that FromExceptionEnricher is called.
        promise.Set(TError(ex));
    } catch (const std::exception& ex) {
        promise.Set(TError(ex));
    } catch (const NConcurrency::TFiberCanceledException&) {
        if (auto error = promise.GetCancelationError(); !error.IsOK()) {
            promise.Set(std::move(error));
        } else {
            promise.Set(TryExtractCancelationError());
        }
    }
}

template <class R, class T, class... TArgs>
    requires (!NDetail::IsFuture<R>)
struct TPromiseSetter<T, R(TArgs...)>
{
    template <class... TCallArgs>
    static void Do(const TPromise<T>& promise, const TCallback<T(TArgs...)>& callback, TCallArgs&&... args)
    {
        InterceptExceptions(
            promise,
            [&] {
                promise.Set(callback(std::forward<TCallArgs>(args)...));
            });
    }
};

template <class R, class T, class... TArgs>
struct TPromiseSetter<T, TErrorOr<R>(TArgs...)>
{
    template <class... TCallArgs>
    static void Do(const TPromise<T>& promise, const TCallback<TErrorOr<R>(TArgs...)>& callback, TCallArgs&&... args)
    {
        InterceptExceptions(
            promise,
            [&] {
                promise.Set(callback(std::forward<TCallArgs>(args)...));
            });
    }
};

template <class... TArgs>
struct TPromiseSetter<void, void(TArgs...)>
{
    template <class... TCallArgs>
    static void Do(const TPromise<void>& promise, const TCallback<void(TArgs...)>& callback, TCallArgs&&... args)
    {
        InterceptExceptions(
            promise,
            [&] {
                callback(std::forward<TCallArgs>(args)...);
                promise.Set();
            });
    }
};

template <class F, class T, class... TArgs>
    requires NDetail::IsFuture<F>
struct TPromiseSetter<T, F(TArgs...)>
{
    template <class... TCallArgs>
    static void Do(const TPromise<T>& promise, const TCallback<F(TArgs...)>& callback, TCallArgs&&... args)
    {
        InterceptExceptions(
            promise,
            [&] {
                promise.SetFrom(callback(std::forward<TCallArgs>(args)...));
            });
    }
};

template <class F, class T, class... TArgs>
    requires NDetail::IsFuture<F>
struct TPromiseSetter<T, TErrorOr<F>(TArgs...)>
{
    template <class... TCallArgs>
    static void Do(const TPromise<T>& promise, const TCallback<F(TArgs...)>& callback, TCallArgs&&... args)
    {
        InterceptExceptions(
            promise,
            [&] {
                auto result = callback(std::forward<TCallArgs>(args)...);
                if (result.IsOK()) {
                    promise.SetFrom(std::move(result));
                } else {
                    promise.Set(TError(result));
                }
            });
    }
};

template <class R, class T>
void ApplyHelperHandler(const TPromise<T>& promise, const TCallback<R()>& callback, const TError& value)
{
    if (value.IsOK()) {
        TPromiseSetter<T, R()>::Do(promise, callback);
    } else {
        promise.Set(TError(value));
    }
}

template <class R, class T, class U>
void ApplyHelperHandler(const TPromise<T>& promise, const TCallback<R(const U&)>& callback, const TErrorOr<U>& value)
{
    if (value.IsOK()) {
        TPromiseSetter<T, R(const U&)>::Do(promise, callback, value.Value());
    } else {
        promise.Set(TError(value));
    }
}

template <class R, class T, class U>
void ApplyHelperHandler(const TPromise<T>& promise, const TCallback<R(const TErrorOr<U>&)>& callback, const TErrorOr<U>& value)
{
    TPromiseSetter<T, R(const TErrorOr<U>&)>::Do(promise, callback, value);
}

template <class R, class T, class S>
TFuture<R> ApplyHelper(const TIntrusivePtr<TFutureState<T>>& impl, TCallback<S> callback)
{
    YT_ASSERT(impl);

    auto promise = NewPromise<R>();

    impl->Subscribe(BIND_NO_PROPAGATE([=, callback = std::move(callback)] (const TErrorOr<T>& value) {
        ApplyHelperHandler(promise, callback, value);
    }));

    promise.OnCanceled(BIND_NO_PROPAGATE([cancelable = impl->AsCancelable()] (const TError& error) {
        cancelable.Cancel(error);
    }));

    return promise;
}

template <class R, class T, class U>
void ApplyHelperHandler(const TPromise<T>& promise, const TCallback<R(U&&)>& callback, TErrorOr<U>&& value)
{
    if (value.IsOK()) {
        TPromiseSetter<T, R(U&&)>::Do(promise, callback, std::move(value.Value()));
    } else {
        promise.Set(TError(value));
    }
}

template <class R, class T, class U>
void ApplyHelperHandler(const TPromise<T>& promise, const TCallback<R(TErrorOr<U>&&)>& callback, TErrorOr<U>&& value)
{
    TPromiseSetter<T, R(TErrorOr<U>&&)>::Do(promise, callback, std::move(value));
}

template <class R, class T, class S>
TFuture<R> ApplyUniqueHelper(const TIntrusivePtr<TFutureState<T>>& impl, TCallback<S> callback)
{
    YT_ASSERT(impl);

    auto promise = NewPromise<R>();

    impl->SubscribeUnique(BIND_NO_PROPAGATE([=, callback = std::move(callback)] (TErrorOr<T>&& value) {
        ApplyHelperHandler(promise, callback, std::move(value));
    }));

    promise.OnCanceled(BIND_NO_PROPAGATE([cancelable = impl->AsCancelable()] (const TError& error) {
        cancelable.Cancel(error);
    }));

    return promise;
}

template <class TTimeoutOrDeadline>
TError MakeFutureTimeoutError(TTimeoutOrDeadline timeoutOrDeadline, const TFutureTimeoutOptions& options)
{
    auto error = TError(EErrorCode::Timeout, "Operation timed out");
    if constexpr (std::is_same_v<TTimeoutOrDeadline, TDuration>) {
        error.Add("timeout", timeoutOrDeadline);
    }
    if constexpr (std::is_same_v<TTimeoutOrDeadline, TInstant>) {
        error.Add("deadline", timeoutOrDeadline);
    }
    if (!options.Error.IsOK()) {
        error = options.Error.With(std::move(error));
    }

    return error;
}

template <class T, class TTimeoutOrDeadline>
TFuture<T> ApplyTimeoutHelper(
    const TFutureBase<T>& this_,
    TTimeoutOrDeadline timeoutOrDeadline,
    TFutureTimeoutOptions options)
{
    auto promise = NewPromise<T>();

    auto cookie = NConcurrency::TDelayedExecutor::Submit(
        BIND_NO_PROPAGATE([=, cancelable = this_.AsCancelable()] (bool aborted) {
            TError error;
            if (aborted) {
                error = TError(NYT::EErrorCode::Canceled, "Operation aborted");
                if (!options.Error.IsOK()) {
                    error = options.Error.With(std::move(error));
                }
            } else {
                error = MakeFutureTimeoutError(timeoutOrDeadline, options);
            }
            promise.TrySet(error);
            cancelable.Cancel(error);
        }),
        timeoutOrDeadline,
        options.Invoker);

    this_.Subscribe(BIND_NO_PROPAGATE([=] (const TErrorOr<T>& value) {
        NConcurrency::TDelayedExecutor::Cancel(cookie);
        promise.TrySet(value);
    }));

    promise.OnCanceled(BIND_NO_PROPAGATE([=, cancelable = this_.AsCancelable()] (const TError& error) {
        NConcurrency::TDelayedExecutor::Cancel(cookie);
        cancelable.Cancel(error);
    }));

    return promise;
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NDetail

////////////////////////////////////////////////////////////////////////////////

template <class T>
TPromise<T> NewPromise()
{
    return TPromise<T>(New<NYT::NDetail::TPromiseState<T>>(
        /*promiseRefCount*/ 1,
        /*futureRefCount*/ 1,
        /*cancelableRefCount*/ 1));
}

template <class T>
TPromise<T> MakePromise(TErrorOr<T> value)
{
    return TPromise<T>(New<NYT::NDetail::TPromiseState<T>>(
        /*promiseRefCount*/ 1,
        /*futureRefCount*/ 1,
        /*cancelableRefCount*/ 1,
        std::move(value)));
}

template <class T>
TPromise<T> MakePromise(T value)
{
    return TPromise<T>(New<NYT::NDetail::TPromiseState<T>>(
        /*promiseRefCount*/ 1,
        /*futureRefCount*/ 1,
        /*cancelableRefCount*/ 1,
        std::move(value)));
}

template <class T>
TFuture<T> MakeFuture(TErrorOr<T> value)
{
    return TFuture<T>(New<NYT::NDetail::TPromiseState<T>>(
        /*promiseRefCount*/ 0,
        /*futureRefCount*/ 1,
        /*cancelableRefCount*/ 1,
        std::move(value)));
}

template <class T>
TFuture<T> MakeFuture(T value)
{
    return TFuture<T>(New<NYT::NDetail::TPromiseState<T>>(
        /*promiseRefCount*/ 0,
        /*futureRefCount*/ 1,
        /*cancelableRefCount*/ 1,
        std::move(value)));
}

////////////////////////////////////////////////////////////////////////////////

inline bool operator==(const TCancelable& lhs, const TCancelable& rhs)
{
    return lhs.Impl_ == rhs.Impl_;
}

inline void swap(TCancelable& lhs, TCancelable& rhs)
{
    using std::swap;
    swap(lhs.Impl_, rhs.Impl_);
}

template <class T>
bool operator==(const TFuture<T>& lhs, const TFuture<T>& rhs)
{
    return lhs.Impl_ == rhs.Impl_;
}

template <class T>
void swap(TFuture<T>& lhs, TFuture<T>& rhs)
{
    using std::swap;
    swap(lhs.Impl_, rhs.Impl_);
}

template <class T>
bool operator==(const TPromise<T>& lhs, const TPromise<T>& rhs)
{
    return lhs.Impl_ == rhs.Impl_;
}

template <class T>
void swap(TPromise<T>& lhs, TPromise<T>& rhs)
{
    using std::swap;
    swap(lhs.Impl_, rhs.Impl_);
}

////////////////////////////////////////////////////////////////////////////////

inline TCancelable::operator bool() const
{
    return Impl_.operator bool();
}

inline void TCancelable::Reset()
{
    Impl_.Reset();
}

inline bool TCancelable::Cancel(const TError& error) const
{
    YT_ASSERT(Impl_);
    return Impl_->Cancel(error);
}

inline TCancelable::TCancelable(TIntrusivePtr<NYT::NDetail::TCancelableStateBase> impl)
    : Impl_(std::move(impl))
{ }

////////////////////////////////////////////////////////////////////////////////

template <class T>
TFutureBase<T>::operator bool() const
{
    return Impl_.operator bool();
}

template <class T>
void TFutureBase<T>::Reset()
{
    Impl_.Reset();
}

template <class T>
bool TFutureBase<T>::IsSet() const
{
    YT_ASSERT(Impl_);
    return Impl_->IsSet();
}

template <class T>
bool TFutureBase<T>::IsSetOK() const
{
    YT_ASSERT(Impl_);
    return Impl_->IsSetOK();
}

template <class T>
const TErrorOr<T>& TFutureBase<T>::BlockingGet() const
{
    YT_ASSERT(Impl_);
    return Impl_->Get();
}

template <class T>
const TErrorOr<T>& TFutureBase<T>::GetOrCrash() const
{
    YT_ASSERT(Impl_);
    YT_VERIFY(Impl_->IsSet(), "GetOrCrash must not be called before future is set");
    return Impl_->Get();
}

template <class T>
bool TFutureBase<T>::BlockingWait(TDuration timeout) const
{
    YT_ASSERT(Impl_);
    return Impl_->BlockingWait(timeout);
}

template <class T>
bool TFutureBase<T>::BlockingWait(TInstant deadline) const
{
    YT_ASSERT(Impl_);
    return Impl_->BlockingWait(deadline);
}

template <class T>
std::optional<TErrorOr<T>> TFutureBase<T>::TryGet() const
{
    YT_ASSERT(Impl_);
    return Impl_->TryGet();
}

template <class T>
TFutureCallbackCookie TFutureBase<T>::Subscribe(TCallback<void(const TErrorOr<T>&)> handler) const
{
    YT_ASSERT(Impl_);
    return Impl_->Subscribe(std::move(handler));
}

template <class T>
void TFutureBase<T>::Unsubscribe(TFutureCallbackCookie cookie) const
{
    YT_ASSERT(Impl_);
    Impl_->Unsubscribe(cookie);
}

template <class T>
bool TFutureBase<T>::Cancel(const TError& error) const
{
    YT_ASSERT(Impl_);
    return Impl_->Cancel(error);
}

template <class T>
TFuture<T> TFutureBase<T>::ToUncancelable() const
{
    if (!Impl_ || IsSet()) {
        return TFuture<T>(Impl_);
    }

    auto promise = NewPromise<T>();

    this->Subscribe(BIND_NO_PROPAGATE([=] (const TErrorOr<T>& value) {
        promise.Set(value);
    }));

    static const auto NoopHandler = BIND_NO_PROPAGATE([] (const TError&) { });
    promise.OnCanceled(NoopHandler);

    return promise;
}

template <class T>
TFuture<T> TFutureBase<T>::ToImmediatelyCancelable(bool propagateCancelation) const
{
    if (!Impl_) {
        return TFuture<T>();
    }

    auto promise = NewPromise<T>();

    this->Subscribe(BIND_NO_PROPAGATE([=] (const TErrorOr<T>& value) {
        promise.TrySet(value);
    }));

    promise.OnCanceled(BIND_NO_PROPAGATE([=, cancelable = propagateCancelation ? AsCancelable() : TCancelable()] (const TError& error) {
        if (propagateCancelation) {
            cancelable.Cancel(error);
        }
        promise.TrySet(NYT::NDetail::WrapIntoCancelationError(error));
    }));

    return promise;
}

template <class T>
TFuture<T> TFutureBase<T>::WithDeadline(
    TInstant deadline,
    TFutureTimeoutOptions options) const
{
    YT_ASSERT(Impl_);

    if (deadline <= GetInstant()) {
        if (IsSet()) {
            if (GetOrCrash().IsOK()) {
                return MakeFuture<T>(NDetail::MakeFutureTimeoutError(deadline, options));
            }

            return TFuture<T>(Impl_);
        }

        auto error = NDetail::MakeFutureTimeoutError(deadline, options);
        if (options.Invoker) {
            options.Invoker->Invoke(BIND_NO_PROPAGATE([cancelable = AsCancelable(), error] {
                cancelable.Cancel(error);
            }));
        } else {
            Cancel(error);
        }

        return MakeFuture<T>(std::move(error));
    }

    if (IsSet()) {
        return TFuture<T>(Impl_);
    }

    return NYT::NDetail::ApplyTimeoutHelper(*this, deadline, std::move(options));
}

template <class T>
TFuture<T> TFutureBase<T>::WithDeadline(
    std::optional<TInstant> deadline,
    TFutureTimeoutOptions options) const
{
    return deadline ? WithDeadline(*deadline, std::move(options)) : TFuture<T>(Impl_);
}

template <class T>
TFuture<T> TFutureBase<T>::WithTimeout(
    TDuration timeout,
    TFutureTimeoutOptions options) const
{
    YT_ASSERT(Impl_);

    if (IsSet()) {
        return TFuture<T>(Impl_);
    }

    return NYT::NDetail::ApplyTimeoutHelper(*this, timeout, std::move(options));
}

template <class T>
TFuture<T> TFutureBase<T>::WithTimeout(
    std::optional<TDuration> timeout,
    TFutureTimeoutOptions options) const
{
    return timeout ? WithTimeout(*timeout, std::move(options)) : TFuture<T>(Impl_);
}

template <class T>
template <class R>
TFuture<R> TFutureBase<T>::Apply(TCallback<R(const TErrorOr<T>&)> callback) const
{
    return NYT::NDetail::ApplyHelper<R>(Impl_, std::move(callback));
}

template <class T>
template <class R>
TFuture<R> TFutureBase<T>::Apply(TCallback<TErrorOr<R>(const TErrorOr<T>&)> callback) const
{
    return NYT::NDetail::ApplyHelper<R>(Impl_, std::move(callback));
}

template <class T>
template <class R>
TFuture<R> TFutureBase<T>::Apply(TCallback<TFuture<R>(const TErrorOr<T>&)> callback) const
{
    return NYT::NDetail::ApplyHelper<R>(Impl_, std::move(callback));
}

template <class T>
template <class U>
TFuture<U> TFutureBase<T>::As() const&
{
    // Fast path for void conversion.
    if constexpr (std::is_same_v<U, void>) {
        return TFuture<void>(Impl_);
    }

    if (!Impl_) {
        return TFuture<U>();
    }

    auto promise = NewPromise<U>();

    Subscribe(BIND_NO_PROPAGATE([=] (const TErrorOr<T>& value) {
        promise.Set(TErrorOr<U>(value));
    }));

    promise.OnCanceled(BIND_NO_PROPAGATE([cancelable = AsCancelable()] (const TError& error) {
        cancelable.Cancel(error);
    }));

    return promise;
}

template <class T>
template <class U>
TFuture<U> TFutureBase<T>::As() &&
{
    // Fast path for void conversion.
    if constexpr (std::is_same_v<U, void>) {
        return TFuture<void>(std::move(Impl_));
    }

    // This overload makes little sense for arbitrary type conversions.
    return As<U>();
}

template <class T>
TFuture<void> TFutureBase<T>::AsVoid() const&
{
    return TFuture<void>(Impl_);
}

template <class T>
TFuture<void> TFutureBase<T>::AsVoid() &&
{
    return TFuture<void>(std::move(Impl_));
}

// NB: In contrast to AsVoid, one cannot add (a more efficent) &&-overload
// here as future-to-cancelable conversion must involve toggling ref-counters.
// See TCancelableStateBase.
template <class T>
TCancelable TFutureBase<T>::AsCancelable() const
{
    return TCancelable(Impl_);
}

template <class T>
TUniqueFuture<T> TFutureBase<T>::AsUnique() const&
{
    return TUniqueFuture<T>(this->Impl_);
}

template <class T>
TUniqueFuture<T> TFutureBase<T>::AsUnique() &&
{
    return TUniqueFuture<T>(std::move(this->Impl_));
}

template <class T>
TFutureBase<T>::TFutureBase(TIntrusivePtr<NYT::NDetail::TFutureState<T>> impl)
    : Impl_(std::move(impl))
{ }

template <class T>
constexpr TFutureBase<T>::TFutureBase(NDetail::TOKFutureTag, NYT::NDetail::TFutureState<T>* impl)
    : Impl_(impl, /*addReference*/ false)
{ }

////////////////////////////////////////////////////////////////////////////////

template <class T>
TFuture<T>::TFuture(std::nullopt_t)
{ }

template <class T>
template <class R>
TFuture<R> TFuture<T>::Apply(TCallback<R(const T&)> callback) const
{
    return NYT::NDetail::ApplyHelper<R>(this->Impl_, callback);
}

template <class T>
template <class R>
TFuture<R> TFuture<T>::Apply(TCallback<R(T)> callback) const
{
    return this->Apply(TCallback<R(const T&)>(callback));
}

template <class T>
template <class R>
TFuture<R> TFuture<T>::Apply(TCallback<TFuture<R>(const T&)> callback) const
{
    return NYT::NDetail::ApplyHelper<R>(this->Impl_, callback);
}

template <class T>
template <class R>
TFuture<R> TFuture<T>::Apply(TCallback<TUniqueFuture<R>(const T&)> callback) const
{
    return NYT::NDetail::ApplyHelper<R>(this->Impl_, callback);
}

template <class T>
template <class R>
TFuture<R> TFuture<T>::Apply(TCallback<TFuture<R>(T)> callback) const
{
    return this->Apply(TCallback<TFuture<R>(const T&)>(callback));
}

template <class T>
template <class R>
TFuture<R> TFuture<T>::Apply(TCallback<TUniqueFuture<R>(T)> callback) const
{
    return this->Apply(TCallback<TUniqueFuture<R>(const T&)>(callback));
}

template <class T>
TFuture<T>::TFuture(TIntrusivePtr<NYT::NDetail::TFutureState<T>> impl)
    : TFutureBase<T>(std::move(impl))
{ }

////////////////////////////////////////////////////////////////////////////////

inline TFuture<void>::TFuture(std::nullopt_t)
{ }

constexpr TFuture<void>::TFuture(NDetail::TOKFutureTag, NDetail::TFutureState<void>* impl)
    : TFutureBase<void>(NDetail::TOKFutureTag(), impl)
{ }

template <class R>
TFuture<R> TFuture<void>::Apply(TCallback<R()> callback) const
{
    return NYT::NDetail::ApplyHelper<R>(this->Impl_, callback);
}

template <class R>
TFuture<R> TFuture<void>::Apply(TCallback<TErrorOr<R>()> callback) const
{
    return NYT::NDetail::ApplyHelper<R>(this->Impl_, callback);
}

template <class R>
TFuture<R> TFuture<void>::Apply(TCallback<TFuture<R>()> callback) const
{
    return NYT::NDetail::ApplyHelper<R>(this->Impl_, callback);
}

template <class R>
TFuture<R> TFuture<void>::Apply(TCallback<TUniqueFuture<R>()> callback) const
{
    return NYT::NDetail::ApplyHelper<R>(this->Impl_, callback);
}

inline TFuture<void>::TFuture(TIntrusivePtr<NYT::NDetail::TFutureState<void>> impl)
    : TFutureBase<void>(std::move(impl))
{ }

////////////////////////////////////////////////////////////////////////////////

template <class T>
TErrorOr<T> TUniqueFutureBase<T>::BlockingGet() const
{
    YT_ASSERT(this->Impl_);
    return this->Impl_->GetUnique();
}

template <class T>
TErrorOr<T> TUniqueFutureBase<T>::GetOrCrash() const
{
    YT_ASSERT(this->Impl_);
    YT_VERIFY(this->Impl_->IsSet(), "GetOrCrash must not be called before future is set");
    return this->Impl_->GetUnique();
}

template <class T>
std::optional<TErrorOr<T>> TUniqueFutureBase<T>::TryGet() const
{
    YT_ASSERT(this->Impl_);
    return this->Impl_->TryGetUnique();
}

template <class T>
void TUniqueFutureBase<T>::Subscribe(TCallback<void(TErrorOr<T>&&)> handler) const
{
    YT_ASSERT(this->Impl_);
    this->Impl_->SubscribeUnique(std::move(handler));
}

template <class T>
template <class R>
TFuture<R> TUniqueFutureBase<T>::Apply(TCallback<R(TErrorOr<T>&&)> callback) const
{
    return NYT::NDetail::ApplyUniqueHelper<R>(this->Impl_, std::move(callback));
}

template <class T>
template <class R>
TFuture<R> TUniqueFutureBase<T>::Apply(TCallback<TErrorOr<R>(TErrorOr<T>&&)> callback) const
{
    return NYT::NDetail::ApplyUniqueHelper<R>(this->Impl_, std::move(callback));
}

template <class T>
template <class R>
TFuture<R> TUniqueFutureBase<T>::Apply(TCallback<TFuture<R>(TErrorOr<T>&&)> callback) const
{
    return NYT::NDetail::ApplyUniqueHelper<R>(this->Impl_, std::move(callback));
}

template <class T>
template <class R>
TFuture<R> TUniqueFutureBase<T>::Apply(TCallback<TUniqueFuture<R>(TErrorOr<T>&&)> callback) const
{
    return NYT::NDetail::ApplyUniqueHelper<R>(this->Impl_, std::move(callback));
}

////////////////////////////////////////////////////////////////////////////////

template <class T>
template <class R>
TFuture<R> TUniqueFuture<T>::Apply(TCallback<R(T&&)> callback) const
{
    return NYT::NDetail::ApplyUniqueHelper<R>(this->Impl_, callback);
}

template <class T>
template <class R>
TFuture<R> TUniqueFuture<T>::Apply(TCallback<TFuture<R>(T&&)> callback) const
{
    return NYT::NDetail::ApplyUniqueHelper<R>(this->Impl_, callback);
}

template <class T>
template <class R>
TFuture<R> TUniqueFuture<T>::Apply(TCallback<TUniqueFuture<R>(T&&)> callback) const
{
    return NYT::NDetail::ApplyUniqueHelper<R>(this->Impl_, callback);
}

////////////////////////////////////////////////////////////////////////////////

template <class R>
TFuture<R> TUniqueFuture<void>::Apply(TCallback<R()> callback) const
{
    return NYT::NDetail::ApplyUniqueHelper<R>(this->Impl_, callback);
}

template <class R>
TFuture<R> TUniqueFuture<void>::Apply(TCallback<TErrorOr<R>()> callback) const
{
    return NYT::NDetail::ApplyUniqueHelper<R>(this->Impl_, callback);
}

template <class R>
TFuture<R> TUniqueFuture<void>::Apply(TCallback<TFuture<R>()> callback) const
{
    return NYT::NDetail::ApplyUniqueHelper<R>(this->Impl_, callback);
}

template <class R>
TFuture<R> TUniqueFuture<void>::Apply(TCallback<TUniqueFuture<R>()> callback) const
{
    return NYT::NDetail::ApplyUniqueHelper<R>(this->Impl_, callback);
}

////////////////////////////////////////////////////////////////////////////////

template <class T>
TPromiseBase<T>::operator bool() const
{
    return Impl_.operator bool();
}

template <class T>
void TPromiseBase<T>::Reset()
{
    Impl_.Reset();
}

template <class T>
bool TPromiseBase<T>::IsSet() const
{
    YT_ASSERT(Impl_);
    return Impl_->IsSet();
}

template <class T>
bool TPromiseBase<T>::IsSetOK() const
{
    YT_ASSERT(Impl_);
    return Impl_->IsSetOK();
}

template <class T>
void TPromiseBase<T>::Set(const TErrorOr<T>& value) const
{
    YT_ASSERT(Impl_);
    Impl_->Set(value);
}

template <class T>
void TPromiseBase<T>::Set(TErrorOr<T>&& value) const
{
    YT_ASSERT(Impl_);
    Impl_->Set(std::move(value));
}

template <class T>
template <class U>
void TPromiseBase<T>::SetFrom(const TFuture<U>& another) const
{
    YT_ASSERT(Impl_);
    another.Subscribe(BIND_NO_PROPAGATE([this_ = *this] (const TErrorOr<U>& value)   {
        this_.Set(value);
    }));
    OnCanceled(BIND_NO_PROPAGATE([anotherCancelable = another.AsCancelable()] (const TError& error) {
        anotherCancelable.Cancel(error);
    }));
}

template <class T>
template <class U>
void TPromiseBase<T>::SetFrom(const TUniqueFuture<U>& another) const
{
    YT_ASSERT(Impl_);
    another.Subscribe(BIND_NO_PROPAGATE([this_ = *this] (TErrorOr<U>&& value)   {
        this_.Set(std::move(value));
    }));
    OnCanceled(BIND_NO_PROPAGATE([anotherCancelable = another.AsCancelable()] (const TError& error) {
        anotherCancelable.Cancel(error);
    }));
}

template <class T>
bool TPromiseBase<T>::TrySet(const TErrorOr<T>& value) const
{
    YT_ASSERT(Impl_);
    return Impl_->TrySet(value);
}

template <class T>
bool TPromiseBase<T>::TrySet(TErrorOr<T>&& value) const
{
    YT_ASSERT(Impl_);
    return Impl_->TrySet(std::move(value));
}

template <class T>
template <class U>
inline void TPromiseBase<T>::TrySetFrom(const TFuture<U>& another) const
{
    YT_ASSERT(Impl_);
    another.Subscribe(BIND_NO_PROPAGATE([this_ = *this] (const TErrorOr<U>& value) {
        this_.TrySet(value);
    }));
    OnCanceled(BIND_NO_PROPAGATE([anotherCancelable = another.AsCancelable()] (const TError& error) {
        anotherCancelable.Cancel(error);
    }));
}

template <class T>
const TErrorOr<T>& TPromiseBase<T>::BlockingGet() const
{
    YT_ASSERT(Impl_);
    return Impl_->Get();
}

template <class T>
const TErrorOr<T>& TPromiseBase<T>::GetOrCrash() const
{
    YT_ASSERT(Impl_);
    YT_VERIFY(Impl_->IsSet(), "GetOrCrash must not be called before promise is set");
    return Impl_->Get();
}

template <class T>
std::optional<TErrorOr<T>> TPromiseBase<T>::TryGet() const
{
    YT_ASSERT(Impl_);
    return Impl_->TryGet();
}

template <class T>
bool TPromiseBase<T>::IsCanceled() const
{
    return Impl_->IsCanceled();
}

template <class T>
TError TPromiseBase<T>::GetCancelationError() const
{
    if (!IsCanceled()) {
        return TError{};
    }
    return Impl_->GetCancelationError();
}

template <class T>
bool TPromiseBase<T>::OnCanceled(TCallback<void(const TError&)> handler) const
{
    YT_ASSERT(Impl_);
    return Impl_->OnCanceled(std::move(handler));
}

template <class T>
TFuture<T> TPromiseBase<T>::ToFuture() const
{
    return TFuture<T>(Impl_);
}

template <class T>
TPromiseBase<T>::operator TFuture<T>() const
{
    return TFuture<T>(Impl_);
}

template <class T>
TPromiseBase<T>::operator TUniqueFuture<T>() const
{
    return TFuture<T>(Impl_).AsUnique();
}

template <class T>
TPromiseBase<T>::TPromiseBase(TIntrusivePtr<NYT::NDetail::TPromiseState<T>> impl)
    : Impl_(std::move(impl))
{ }

////////////////////////////////////////////////////////////////////////////////

template <class T>
TPromise<T>::TPromise(std::nullopt_t)
{ }

template <class T>
void TPromise<T>::Set(const T& value) const
{
    YT_ASSERT(this->Impl_);
    this->Impl_->Set(value);
}

template <class T>
void TPromise<T>::Set(T&& value) const
{
    YT_ASSERT(this->Impl_);
    this->Impl_->Set(std::move(value));
}

template <class T>
void TPromise<T>::Set(const TError& error) const
{
    YT_ASSERT(this->Impl_);
    this->Impl_->Set(error);
}

template <class T>
void TPromise<T>::Set(TError&& error) const
{
    YT_ASSERT(this->Impl_);
    this->Impl_->Set(std::move(error));
}

template <class T>
bool TPromise<T>::TrySet(const T& value) const
{
    YT_ASSERT(this->Impl_);
    return this->Impl_->TrySet(value);
}

template <class T>
bool TPromise<T>::TrySet(T&& value) const
{
    YT_ASSERT(this->Impl_);
    return this->Impl_->TrySet(std::move(value));
}

template <class T>
bool TPromise<T>::TrySet(const TError& error) const
{
    YT_ASSERT(this->Impl_);
    return this->Impl_->TrySet(error);
}

template <class T>
bool TPromise<T>::TrySet(TError&& error) const
{
    YT_ASSERT(this->Impl_);
    return this->Impl_->TrySet(std::move(error));
}

template <class T>
TPromise<T>::TPromise(TIntrusivePtr<NYT::NDetail::TPromiseState<T>> impl)
    : TPromiseBase<T>(std::move(impl))
{ }

////////////////////////////////////////////////////////////////////////////////

inline TPromise<void>::TPromise(std::nullopt_t)
{ }

inline void TPromise<void>::Set() const
{
    YT_ASSERT(this->Impl_);
    this->Impl_->Set(TError());
}

inline bool TPromise<void>::TrySet() const
{
    YT_ASSERT(this->Impl_);
    return this->Impl_->TrySet(TError());
}

inline TPromise<void>::TPromise(TIntrusivePtr<NYT::NDetail::TPromiseState<void>> impl)
    : TPromiseBase<void>(std::move(impl))
{ }

////////////////////////////////////////////////////////////////////////////////

namespace NDetail {

template <class TSignature>
struct TAsyncViaHelper;

template <class R, class... TArgs>
struct TAsyncViaHelper<R(TArgs...)>
{
    using TUnderlying = typename TFutureTraits<R>::TUnderlying;
    using TWrapped = typename TFutureTraits<R>::TWrapped;
    using TSourceCallback = TExtendedCallback<R(TArgs...)>;
    using TTargetCallback = TExtendedCallback<TWrapped(TArgs...)>;

    static void Inner(
        const TSourceCallback& this_,
        const TPromise<TUnderlying>& promise,
        TArgs... args)
    {
        auto canceler = NConcurrency::GetCurrentFiberCanceler();
        if (canceler) {
            promise.OnCanceled(std::move(canceler));
        }

        if (promise.IsCanceled()) {
            promise.Set(TError(
                NYT::EErrorCode::Canceled,
                "Computation was canceled before it was started"));
            return;
        }

        NYT::NDetail::TPromiseSetter<TUnderlying, R(TArgs...)>::Do(promise, this_, std::forward<TArgs>(args)...);
    }

    static TWrapped Outer(
        TSourceCallback this_,
        const IInvokerPtr& invoker,
        TArgs... args)
    {
        auto promise = NewPromise<TUnderlying>();
        auto makeOnSuccess = [&] <size_t... Indeces> (std::index_sequence<Indeces...>) mutable {
            return
                [
                    promise,
                    this_ = std::move(this_),
                    // NB(arkady-e1ppa): TArgs = [std::tuple<...>] will cause
                    // copy/move ctor inference instead of a nested tuple if we don't
                    // write template arguments explicitly.
                    tuple = std::tuple<std::remove_reference_t<TArgs>...>(std::forward<TArgs>(args)...)
                ] () mutable {
                    if constexpr (sizeof...(TArgs) == 0) {
                        Y_UNUSED(tuple);
                    }
                    Inner(std::move(this_), promise, std::forward<TArgs>(std::get<Indeces>(tuple))...);
                };
        };

        invoker->Invoke(MakeGuardedCallback(
            BIND_NO_PROPAGATE(makeOnSuccess(std::make_index_sequence<sizeof...(TArgs)>())),
            BIND_NO_PROPAGATE([promise] {
                promise.Set(TryExtractCancelationError());
            })));
        return TWrapped(promise);
    }

    static TWrapped OuterGuarded(
        TSourceCallback this_,
        const IInvokerPtr& invoker,
        TError cancellationError,
        TArgs... args)
    {
        auto promise = NewPromise<TUnderlying>();
        auto makeOnSuccess = [&] <size_t... Indeces> (std::index_sequence<Indeces...>) mutable {
            return
                [
                    promise,
                    this_ = std::move(this_),
                    tuple = std::tuple<std::remove_reference_t<TArgs>...>(std::forward<TArgs>(args)...)
                ] () mutable {
                    if constexpr (sizeof...(TArgs) == 0) {
                        Y_UNUSED(tuple);
                    }
                    Inner(std::move(this_), promise, std::forward<TArgs>(std::get<Indeces>(tuple))...);
                };
        };

        invoker->Invoke(MakeGuardedCallback(
            BIND_NO_PROPAGATE(makeOnSuccess(std::make_index_sequence<sizeof...(TArgs)>())),
            BIND_NO_PROPAGATE([promise, cancellationError = std::move(cancellationError)] {
                promise.Set(std::move(cancellationError));
            })));
        return TWrapped(promise);
    }

    static TTargetCallback Do(
        TSourceCallback this_,
        IInvokerPtr invoker)
    {
        return BIND_NO_PROPAGATE(&Outer, std::move(this_), std::move(invoker));
    }

    static TTargetCallback DoGuarded(
        TSourceCallback this_,
        IInvokerPtr invoker,
        TError cancellationError)
    {
        return BIND_NO_PROPAGATE(
            &OuterGuarded,
            std::move(this_),
            std::move(invoker),
            std::move(cancellationError));
    }
};

} // namespace NDetail

template <class R, class... TArgs>
TExtendedCallback<typename TFutureTraits<R>::TWrapped(TArgs...)>
TExtendedCallback<R(TArgs...)>::AsyncVia(IInvokerPtr invoker) const &
{
    return NYT::NDetail::TAsyncViaHelper<R(TArgs...)>::Do(*this, std::move(invoker));
}

template <class R, class... TArgs>
TExtendedCallback<typename TFutureTraits<R>::TWrapped(TArgs...)>
TExtendedCallback<R(TArgs...)>::AsyncVia(IInvokerPtr invoker) &&
{
    return NYT::NDetail::TAsyncViaHelper<R(TArgs...)>::Do(std::move(*this), std::move(invoker));
}

template <class R, class... TArgs>
TExtendedCallback<typename TFutureTraits<R>::TWrapped(TArgs...)>
TExtendedCallback<R(TArgs...)>::AsyncViaGuarded(IInvokerPtr invoker, TError cancellationError) const &
{
    return NYT::NDetail::TAsyncViaHelper<R(TArgs...)>::DoGuarded(*this, std::move(invoker), std::move(cancellationError));
}

template <class R, class... TArgs>
TExtendedCallback<typename TFutureTraits<R>::TWrapped(TArgs...)>
TExtendedCallback<R(TArgs...)>::AsyncViaGuarded(IInvokerPtr invoker, TError cancellationError) &&
{
    return NYT::NDetail::TAsyncViaHelper<R(TArgs...)>::DoGuarded(std::move(*this), std::move(invoker), std::move(cancellationError));
}

////////////////////////////////////////////////////////////////////////////////

template <class T>
TFutureHolder<T>::TFutureHolder(std::nullopt_t)
{ }

template <class T>
TFutureHolder<T>::TFutureHolder(TFuture<T> future)
    : Future_(std::move(future))
{ }

template <class T>
TFutureHolder<T>::~TFutureHolder()
{
    if (Future_ && !Future_.IsSet()) {
        Future_.Cancel(TError("Future holder destroyed"));
    }
}

template <class T>
TFutureHolder<T>::operator bool() const
{
    return static_cast<bool>(Future_);
}

template <class T>
TFuture<T>& TFutureHolder<T>::Get()
{
    return Future_;
}

template <class T>
const TFuture<T>& TFutureHolder<T>::Get() const
{
    return Future_;
}

template <class T>
const TFuture<T>& TFutureHolder<T>::operator*() const // noexcept
{
    return Future_;
}

template <class T>
TFuture<T>& TFutureHolder<T>::operator*() // noexcept
{
    return Future_;
}

template <class T>
const TFuture<T>* TFutureHolder<T>::operator->() const // noexcept
{
    return &Future_;
}

template <class T>
TFuture<T>* TFutureHolder<T>::operator->() // noexcept
{
    return &Future_;
}

////////////////////////////////////////////////////////////////////////////////

namespace NDetail {

template <class T>
concept CLightweight =
    std::default_initializable<T> &&
    std::is_trivially_destructible_v<T> &&
    std::is_move_assignable_v<T>;

template <class T>
class TFutureCombinerResultHolderStorage
{
public:
    constexpr explicit TFutureCombinerResultHolderStorage(size_t size)
        : Impl_(size)
    { }

    template <class... TArgs>
        requires std::constructible_from<T, TArgs...>
    constexpr void ConstructAt(size_t index, TArgs&&... args)
    {
        Impl_[index].emplace(std::forward<TArgs>(args)...);
    }

    constexpr std::vector<T> VectorFromThis() &&
    {
        std::vector<T> result;

        result.reserve(Impl_.size());

        for (auto& opt : Impl_) {
            YT_VERIFY(opt.has_value());

            result.push_back(std::move(*opt));
        }

        return result;
    }

private:
    std::vector<std::optional<T>> Impl_;
};

template <NDetail::CLightweight T>
class TFutureCombinerResultHolderStorage<T>
{
public:
    constexpr explicit TFutureCombinerResultHolderStorage(size_t size)
        : Impl_(size)
    { }

    template <class... TArgs>
        requires std::constructible_from<T, TArgs...>
    constexpr void ConstructAt(size_t index, TArgs&&... args)
    {
        Impl_[index] = T(std::forward<TArgs>(args)...);
    }

    //! This method is inherently unsafe because it assumes
    //! that you have filled every slot.
    constexpr std::vector<T> VectorFromThis() &&
    {
        return std::move(Impl_);
    }

private:
    std::vector<T> Impl_;
};

template <class T>
class TFutureCombinerResultHolder
{
public:
    using TStorage = TFutureCombinerResultHolderStorage<T>;
    using TResult = std::vector<T>;

    explicit TFutureCombinerResultHolder(int size)
        : Result_(size)
    { }

    bool TrySetResult(int index, const TErrorOr<T>& errorOrValue)
    {
        if (errorOrValue.IsOK()) {
            Result_.ConstructAt(index, errorOrValue.Value());
            return true;
        } else {
            return false;
        }
    }

    bool TrySetPromise(const TPromise<TResult>& promise)
    {
        return promise.TrySet(std::move(Result_).VectorFromThis());
    }

private:
    TStorage Result_;
};

template <class T>
class TFutureCombinerResultHolder<TErrorOr<T>>
{
public:
    using TStorage = TFutureCombinerResultHolderStorage<TErrorOr<T>>;
    using TResult = std::vector<TErrorOr<T>>;

    explicit TFutureCombinerResultHolder(int size)
        : Result_(size)
    { }

    bool TrySetResult(int index, const TErrorOr<T>& errorOrValue)
    {
        Result_.ConstructAt(index, errorOrValue);
        return true;
    }

    bool TrySetPromise(const TPromise<TResult>& promise)
    {
        return promise.TrySet(std::move(Result_).VectorFromThis());
    }

private:
    TStorage Result_;
};

template <>
class TFutureCombinerResultHolder<void>
{
public:
    using TResult = void;

    explicit TFutureCombinerResultHolder(int /*size*/)
    { }

    bool TrySetResult(int /*index*/, const TError& error)
    {
        return error.IsOK();
    }

    bool TrySetPromise(const TPromise<TResult>& promise)
    {
        return promise.TrySet();
    }
};

template <class T>
class TFutureCombinerBase
    : public TRefCounted
{
protected:
    //! Repeated futures occupy distinct input slots.
    const std::vector<TFuture<T>> Futures_;
    const bool CancelInputOnShortcut_;

    TFutureCombinerBase(std::vector<TFuture<T>> futures, bool cancelInputOnShortcut)
        : Futures_(std::move(futures))
        , CancelInputOnShortcut_(cancelInputOnShortcut)
    { }

    void CancelFutures(const TError& error)
    {
        for (const auto& future : Futures_) {
            future.Cancel(error);
        }
    }

    bool TryAcquireCancelationLatch()
    {
        return !CancelationLatch_.exchange(true);
    }

    void OnCanceled(const TError& error)
    {
        if (TryAcquireCancelationLatch()) {
            CancelFutures(error);
        }
    }

    template <class TResult, class TOnResult>
    TFuture<TResult> RunWithTimeout(
        const TPromise<TResult>& promise,
        const TFutureCombinerOptions& options,
        TOnResult onResult)
    {
        ResultLatches_ = std::make_unique<std::atomic<bool>[]>(Futures_.size());
        SubscriptionCookies_.resize(Futures_.size(), NullFutureCallbackCookie);
        for (int index = 0; index < std::ssize(Futures_) && !promise.IsSet(); ++index) {
            SubscriptionCookies_[index] = Futures_[index].Subscribe(BIND_NO_PROPAGATE(
                [this_ = MakeStrong(this), index, onResult] (const TErrorOr<T>& result) {
                    if (this_->TryAcquireResultLatch(index)) {
                        onResult(index, result);
                    }
                }));
        }

        bool propagateCancelation = options.PropagateCancelationToInput;
        if (propagateCancelation) {
            promise.OnCanceled(BIND_NO_PROPAGATE(&TFutureCombinerBase::OnCanceled, MakeWeak(this)));
        }

        // Lock the combiner before accessing its promise or calling onResult.
        auto cookie = NConcurrency::TDelayedExecutor::Submit(
            BIND_NO_PROPAGATE([weakThis = MakeWeak(this), &promise, onResult, propagateCancelation] (bool aborted) {
                auto this_ = weakThis.Lock();
                if (!this_ || promise.IsSet()) {
                    return;
                }

                if (aborted) {
                    auto error = TError(NYT::EErrorCode::Canceled, "Combiner timeout aborted");
                    if (promise.TrySet(error) && this_->CancelInputOnShortcut_ && this_->TryAcquireCancelationLatch()) {
                        this_->CancelFutures(error);
                    }
                    return;
                }

                // Defer shortcut cancelation until repeated inputs have received their timeouts.
                bool cancel = false;
                auto error = TError(NYT::EErrorCode::Timeout, "Operation timed out");
                for (int index = 0; index < std::ssize(this_->Futures_) && !promise.IsSet(); ++index) {
                    if (this_->TryAcquireResultLatch(index)) {
                        if (this_->CancelInputOnShortcut_ && !cancel) {
                            cancel = this_->TryAcquireCancelationLatch();
                        }
                        onResult(index, error);
                    }
                }
                if (cancel && (propagateCancelation || !promise.IsCanceled())) {
                    this_->CancelFutures(error);
                }
            }),
            *options.Timeout,
            options.TimeoutInvoker);

        promise.ToFuture().AsVoid().Subscribe(BIND_NO_PROPAGATE([this_ = MakeStrong(this), cookie] (const TError& /*error*/) {
            NConcurrency::TDelayedExecutor::Cancel(cookie);
            this_->UnsubscribeFromFutures();
        }));
        return promise;
    }

    void RegisterSubscriptionCookies(std::vector<TFutureCallbackCookie>&& cookies)
    {
        SubscriptionCookies_ = std::move(cookies);
        YT_ASSERT(Futures_.size() == SubscriptionCookies_.size());
        MaybeUnsubscribeFromFutures();
    }

    void OnCombinerFinished()
    {
        // Timed combiners unsubscribe via the promise, including on external cancelation.
        if (!ResultLatches_) {
            MaybeUnsubscribeFromFutures();
        }
    }

private:
    //! Only one of caller cancelation, shortcut, and timeout may cancel the inputs.
    std::atomic<bool> CancelationLatch_ = false;
    //! With a timeout, the timer and the input callback compete to deliver each slot once.
    std::unique_ptr<std::atomic<bool>[]> ResultLatches_;
    //! Indexed like Futures_, with a null cookie for slots without a subscription.
    std::vector<TFutureCallbackCookie> SubscriptionCookies_;
    //! Without a timeout, cleanup waits for both cookie registration and combiner completion.
    std::atomic<int> UnsubscribeLatch_ = 0;

    bool TryAcquireResultLatch(int index)
    {
        return !ResultLatches_[index].exchange(true);
    }

    void MaybeUnsubscribeFromFutures()
    {
        if (++UnsubscribeLatch_ == 2) {
            UnsubscribeFromFutures();
        }
    }

    void UnsubscribeFromFutures()
    {
        for (int index = 0; index < std::ssize(Futures_); ++index) {
            Futures_[index].Unsubscribe(SubscriptionCookies_[index]);
        }
    }
};

template <class T>
class TAnyFutureCombiner
    : public TFutureCombinerBase<T>
{
public:
    TAnyFutureCombiner(
        std::vector<TFuture<T>> futures,
        bool skipErrors,
        bool cancelInputOnShortcut)
        : TFutureCombinerBase<T>(std::move(futures), cancelInputOnShortcut)
        , SkipErrors_(skipErrors)
    { }

    TFuture<T> Run(const TFutureCombinerOptions& options)
    {
        if (this->Futures_.empty()) {
            return MakeFuture<T>(TError(
                NYT::EErrorCode::FutureCombinerFailure,
                "Any-of combiner failure: empty input"));
        }

        if (options.Timeout) {
            return this->RunWithTimeout(
                Promise_,
                options,
                [this] (int /*index*/, const TErrorOr<T>& result) {
                    OnFutureSet(result);
                });
        }

        std::vector<TFutureCallbackCookie> subscriptionCookies;
        subscriptionCookies.reserve(this->Futures_.size());
        for (const auto& future : this->Futures_) {
            TFutureCallbackCookie cookie;
            if (future.IsSet()) {
                cookie = NullFutureCallbackCookie;
                OnFutureSet(future.GetOrCrash());
            } else {
                cookie = future.Subscribe(BIND_NO_PROPAGATE(&TAnyFutureCombiner::OnFutureSet, MakeStrong(this)));
            }
            subscriptionCookies.push_back(cookie);
        }
        this->RegisterSubscriptionCookies(std::move(subscriptionCookies));

        if (options.PropagateCancelationToInput) {
            Promise_.OnCanceled(BIND_NO_PROPAGATE(&TAnyFutureCombiner::OnCanceled, MakeWeak(this)));
        }

        return Promise_;
    }

private:
    const bool SkipErrors_;
    const TPromise<T> Promise_ = NewPromise<T>();

    YT_DECLARE_SPIN_LOCK(TSpinLock, ErrorsLock_);
    std::vector<TError> Errors_;

    void OnFutureSet(const TErrorOr<T>& result)
    {
        if (SkipErrors_ && !result.IsOK()) {
            RegisterError(result);
            return;
        }

        if (Promise_.TrySet(result)) {
            this->OnCombinerFinished();
        }

        if (this->CancelInputOnShortcut_ &&
            this->Futures_.size() > 1 &&
            this->TryAcquireCancelationLatch())
        {
            this->CancelFutures(TError(
                NYT::EErrorCode::FutureCombinerShortcut,
                "Any-of combiner shortcut: some response received"));
        }
    }

    void RegisterError(const TError& error)
    {
        auto guard = Guard(ErrorsLock_);

        Errors_.push_back(error);

        if (Errors_.size() < this->Futures_.size()) {
            return;
        }

        auto combinerError = TError(
            NYT::EErrorCode::FutureCombinerFailure,
            "Any-of combiner failure: all responses have failed")
            .With(Errors_);

        guard.Release();

        if (Promise_.TrySet(combinerError)) {
            this->OnCombinerFinished();
        }
    }
};

template <class T, CAnySetMatchingPredicate<T> TPredicate>
class TAnySetMatchingFutureCombiner
    : public TFutureCombinerBase<T>
{
public:
    TAnySetMatchingFutureCombiner(
        std::vector<TFuture<T>> futures,
        TPredicate isMatching,
        bool cancelInputOnShortcut)
        : TFutureCombinerBase<T>(std::move(futures), cancelInputOnShortcut)
        , IsMatching_(std::move(isMatching))
        , Results_(this->Futures_.size())
    { }

    TFuture<TAnySetMatchingResult<T>> Run(const TFutureCombinerOptions& options)
    {
        if (this->Futures_.empty()) {
            return MakeFuture<TAnySetMatchingResult<T>>(TError(
                NYT::EErrorCode::FutureCombinerFailure,
                "Any-set-matching combiner failure: empty input"));
        }

        if (options.Timeout) {
            return this->RunWithTimeout(
                Promise_,
                options,
                [this] (int index, const TErrorOr<T>& result) {
                    OnFutureSet(index, result);
                });
        }

        std::vector<TFutureCallbackCookie> subscriptionCookies;
        subscriptionCookies.reserve(this->Futures_.size());
        for (int index = 0; index < std::ssize(this->Futures_); ++index) {
            const auto& future = this->Futures_[index];
            TFutureCallbackCookie cookie;
            if (future.IsSet()) {
                cookie = NullFutureCallbackCookie;
                OnFutureSet(index, future.GetOrCrash());
            } else {
                cookie = future.Subscribe(
                    BIND_NO_PROPAGATE(&TAnySetMatchingFutureCombiner::OnFutureSet, MakeStrong(this), index));
            }
            subscriptionCookies.push_back(cookie);
        }
        this->RegisterSubscriptionCookies(std::move(subscriptionCookies));

        if (options.PropagateCancelationToInput) {
            Promise_.OnCanceled(BIND_NO_PROPAGATE(&TAnySetMatchingFutureCombiner::OnCanceled, MakeWeak(this)));
        }

        return Promise_;
    }

private:
    const TPredicate IsMatching_;
    const TPromise<TAnySetMatchingResult<T>> Promise_ = NewPromise<TAnySetMatchingResult<T>>();

    YT_DECLARE_SPIN_LOCK(TSpinLock, SpinLock_);
    std::vector<std::optional<TErrorOr<T>>> Results_;
    int ResponseCount_ = 0;
    std::atomic<bool> ResultObtained_ = false;

    void OnFutureSet(int index, const TErrorOr<T>& result) noexcept
    {
        // NB: Relaxed ordering is sufficient since this flag is only a best-effort fast path;
        // SpinLock_ synchronizes access to Results_ and ResponseCount_.
        if (ResultObtained_.load(std::memory_order::relaxed)) {
            return;
        }

        bool isMatching = IsMatching_(result);

        auto guard = Guard(SpinLock_);

        if (ResultObtained_.load(std::memory_order::relaxed)) {
            return;
        }

        Results_[index] = result;
        ++ResponseCount_;

        if (!isMatching && ResponseCount_ != std::ssize(this->Futures_)) {
            return;
        }
        ResultObtained_.store(true, std::memory_order::relaxed);
        guard.Release();

        YT_VERIFY(
            ResponseCount_ != std::ssize(this->Futures_) ||
            std::ranges::all_of(Results_, [] (const auto& result) { return result.has_value(); }));

        TAnySetMatchingResult<T> combinedResult{
            .MatchingIndex = isMatching ? std::optional(index) : std::nullopt,
            .Results = std::move(Results_),
        };

        if (Promise_.TrySet(std::move(combinedResult))) {
            this->OnCombinerFinished();
        }

        if (ResponseCount_ != std::ssize(this->Futures_) &&
            this->CancelInputOnShortcut_ &&
            this->Futures_.size() > 1 &&
            this->TryAcquireCancelationLatch())
        {
            this->CancelFutures(TError(
                NYT::EErrorCode::FutureCombinerShortcut,
                "Any-set-matching combiner shortcut: matching response received"));
        }
    }
};

template <class T, class TResultHolder>
class TAllFutureCombiner
    : public TFutureCombinerBase<T>
{
public:
    TAllFutureCombiner(
        std::vector<TFuture<T>> futures,
        bool cancelInputOnShortcut)
        : TFutureCombinerBase<T>(std::move(futures), cancelInputOnShortcut)
        , ResultHolder_(this->Futures_.size())
    { }

    TFuture<typename TResultHolder::TResult> Run(const TFutureCombinerOptions& options)
    {
        if (this->Futures_.empty()) {
            return MakeFuture<typename TResultHolder::TResult>({});
        }

        if (options.Timeout) {
            return this->RunWithTimeout(
                Promise_,
                options,
                [this] (int index, const TErrorOr<T>& result) {
                    OnFutureSet(index, result);
                });
        }

        for (int index = 0; index < std::ssize(this->Futures_); ++index) {
            const auto& future = this->Futures_[index];
            if (future.IsSet()) {
                OnFutureSet(index, future.GetOrCrash());
            } else {
                future.Subscribe(BIND_NO_PROPAGATE(&TAllFutureCombiner::OnFutureSet, MakeStrong(this), index));
            }
        }

        if (options.PropagateCancelationToInput) {
            Promise_.OnCanceled(BIND_NO_PROPAGATE(&TAllFutureCombiner::OnCanceled, MakeWeak(this)));
        }

        return Promise_;
    }

private:
    const TPromise<typename TResultHolder::TResult> Promise_ = NewPromise<typename TResultHolder::TResult>();

    TResultHolder ResultHolder_;

    std::atomic<int> ResponseCount_ = 0;

    void OnFutureSet(int index, const TErrorOr<T>& result)
    {
        if (!ResultHolder_.TrySetResult(index, result)) {
            TError error(result);
            Promise_.TrySet(error);

            if (this->CancelInputOnShortcut_ &&
                this->Futures_.size() > 1 &&
                this->TryAcquireCancelationLatch())
            {
                this->CancelFutures(TError(
                    NYT::EErrorCode::FutureCombinerShortcut,
                    "All-of combiner shortcut: some response failed")
                    .With(error));
            }

            return;
        }

        if (++ResponseCount_ == std::ssize(this->Futures_)) {
            ResultHolder_.TrySetPromise(Promise_);
        }
    }
};

template <class T, class TResultHolder>
class TAnyNFutureCombiner
    : public TFutureCombinerBase<T>
{
public:
    TAnyNFutureCombiner(
        std::vector<TFuture<T>> futures,
        int n,
        bool skipErrors,
        bool cancelInputOnShortcut)
        : TFutureCombinerBase<T>(std::move(futures), cancelInputOnShortcut)
        , N_(n)
        , SkipErrors_(skipErrors)
        , ResultHolder_(n)
    {
        YT_VERIFY(N_ >= 0);
    }

    TFuture<typename TResultHolder::TResult> Run(const TFutureCombinerOptions& options)
    {
        if (N_ == 0) {
            if (this->CancelInputOnShortcut_ && !this->Futures_.empty()) {
                this->CancelFutures(TError(
                    NYT::EErrorCode::FutureCombinerShortcut,
                    "Any-N-of combiner shortcut: no responses needed"));
            }

            return MakeFuture<typename TResultHolder::TResult>({});
        }

        if (std::ssize(this->Futures_) < N_) {
            if (this->CancelInputOnShortcut_) {
                this->CancelFutures(TError(
                    NYT::EErrorCode::FutureCombinerShortcut,
                    "Any-N-of combiner shortcut: too few inputs given"));
            }

            return MakeFuture<typename TResultHolder::TResult>(TError(
                NYT::EErrorCode::FutureCombinerFailure,
                "Any-N-of combiner failure: %v responses needed, %v inputs given",
                N_,
                this->Futures_.size()));
        }

        if (options.Timeout) {
            return this->RunWithTimeout(
                Promise_,
                options,
                [this] (int index, const TErrorOr<T>& result) {
                    OnFutureSet(index, result);
                });
        }

        std::vector<TFutureCallbackCookie> subscriptionCookies;
        subscriptionCookies.reserve(this->Futures_.size());
        for (int index = 0; index < std::ssize(this->Futures_); ++index) {
            TFutureCallbackCookie cookie;
            const auto& future = this->Futures_[index];
            if (future.IsSet()) {
                cookie = NullFutureCallbackCookie;
                OnFutureSet(index, future.GetOrCrash());
            } else {
                cookie = future.Subscribe(
                    BIND_NO_PROPAGATE(&TAnyNFutureCombiner::OnFutureSet, MakeStrong(this), index));
            }
            subscriptionCookies.push_back(cookie);
        }
        this->RegisterSubscriptionCookies(std::move(subscriptionCookies));

        if (options.PropagateCancelationToInput) {
            Promise_.OnCanceled(BIND_NO_PROPAGATE(&TAnyNFutureCombiner::OnCanceled, MakeWeak(this)));
        }

        return Promise_;
    }

private:
    const int N_;
    const bool SkipErrors_;
    const TPromise<typename TResultHolder::TResult> Promise_ = NewPromise<typename TResultHolder::TResult>();

    TResultHolder ResultHolder_;

    std::atomic<int> ResponseCount_ = 0;
    std::atomic<int> FillCount_ = 0;

    YT_DECLARE_SPIN_LOCK(TSpinLock, ErrorsLock_);
    std::vector<TError> Errors_;

    void OnFutureSet(int /*index*/, const TErrorOr<T>& result)
    {
        if (SkipErrors_ && !result.IsOK()) {
            RegisterError(result);
            return;
        }

        int responseIndex = ResponseCount_++;
        if (responseIndex >= N_) {
            return;
        }

        if (!ResultHolder_.TrySetResult(responseIndex, result)) {
            TError error(result);
            if (Promise_.TrySet(error)) {
                this->OnCombinerFinished();
            }

            if (this->CancelInputOnShortcut_ &&
                this->Futures_.size() > 1 &&
                this->TryAcquireCancelationLatch())
            {
                this->CancelFutures(TError(
                    NYT::EErrorCode::FutureCombinerShortcut,
                    "Any-N-of combiner shortcut: some input failed"));
            }
            return;
        }

        // responseIndex reflects reservation order, not fill order, so the N_-th reserver
        // may run before a lower-indexed slot is written. Trigger on the count of filled
        // slots instead, so all writes are complete and visible.
        if (++FillCount_ == N_) {
            if (ResultHolder_.TrySetPromise(Promise_)) {
                this->OnCombinerFinished();
            }

            if (this->CancelInputOnShortcut_ &&
                N_ < std::ssize(this->Futures_) &&
                this->TryAcquireCancelationLatch())
            {
                this->CancelFutures(TError(
                    NYT::EErrorCode::FutureCombinerShortcut,
                    "Any-N-of combiner shortcut: enough responses received"));
            }
        }
    }

    void RegisterError(const TError& error)
    {
        auto guard = Guard(ErrorsLock_);

        Errors_.push_back(error);

        auto totalCount = std::ssize(this->Futures_);
        auto failedCount = std::ssize(Errors_);
        if (totalCount - failedCount >= N_) {
            return;
        }

        auto combinerError = TError(
            NYT::EErrorCode::FutureCombinerFailure,
            "Any-N-of combiner failure: %v responses needed, %v failed, %v inputs given",
            N_,
            failedCount,
            totalCount)
            .With(Errors_);

        guard.Release();

        if (Promise_.TrySet(combinerError)) {
            this->OnCombinerFinished();
        }

        if (this->CancelInputOnShortcut_ &&
            this->TryAcquireCancelationLatch())
        {
            this->CancelFutures(TError(
                NYT::EErrorCode::FutureCombinerShortcut,
                "Any-N-of combiner shortcut: one of responses failed")
                .With(error));
        }
    }
};

} // namespace NDetail

template <class T>
TFuture<T> AnySucceeded(
    std::vector<TFuture<T>> futures,
    TFutureCombinerOptions options)
{
    if (futures.size() == 1 && !options.Timeout) {
        return std::move(futures[0]);
    }
    return New<NYT::NDetail::TAnyFutureCombiner<T>>(std::move(futures), /*skipErrors*/ true, options.CancelInputOnShortcut)
        ->Run(options);
}

template <class T>
TFuture<T> AnySet(
    std::vector<TFuture<T>> futures,
    TFutureCombinerOptions options)
{
    return New<NYT::NDetail::TAnyFutureCombiner<T>>(std::move(futures), /*skipErrors*/ false, options.CancelInputOnShortcut)
        ->Run(options);
}

template <class T, CAnySetMatchingPredicate<T> TPredicate>
TFuture<TAnySetMatchingResult<T>> AnySetMatching(
    std::vector<TFuture<T>> futures,
    TPredicate isMatching,
    TFutureCombinerOptions options)
{
    return New<NYT::NDetail::TAnySetMatchingFutureCombiner<T, TPredicate>>(
        std::move(futures),
        std::move(isMatching),
        options.CancelInputOnShortcut)
        ->Run(options);
}

template <class T>
TFuture<typename TFutureCombinerTraits<T>::TCombinedVector> AllSucceeded(
    std::vector<TFuture<T>> futures,
    TFutureCombinerOptions options)
{
    auto size = futures.size();
    if constexpr (std::is_same_v<T, void>) {
        if (size == 0) {
            return OKFuture;
        }
        if (size == 1 && !options.Timeout) {
            return std::move(futures[0]);
        }
    }
    using TResultHolder = NYT::NDetail::TFutureCombinerResultHolder<T>;
    return New<NYT::NDetail::TAllFutureCombiner<T, TResultHolder>>(std::move(futures), options.CancelInputOnShortcut)
        ->Run(options);
}

template <class T>
TFuture<std::vector<TErrorOr<T>>> AllSet(
    std::vector<TFuture<T>> futures,
    TFutureCombinerOptions options)
{
    using TResultHolder = NYT::NDetail::TFutureCombinerResultHolder<TErrorOr<T>>;
    return New<NYT::NDetail::TAllFutureCombiner<T, TResultHolder>>(std::move(futures), options.CancelInputOnShortcut)
        ->Run(options);
}

template <class T>
TFuture<std::vector<TErrorOr<T>>> AllSetWithTimeout(
    std::vector<TFuture<T>> futures,
    TDuration timeout,
    TFutureCombinerOptions options,
    IInvokerPtr invoker)
{
    options.Timeout = timeout;
    if (invoker) {
        options.TimeoutInvoker = std::move(invoker);
    }
    return AllSet(std::move(futures), std::move(options));
}

template <class T>
TFuture<typename TFutureCombinerTraits<T>::TCombinedVector> AnyNSucceeded(
    std::vector<TFuture<T>> futures,
    int n,
    TFutureCombinerOptions options)
{
    auto size = futures.size();
    if constexpr (std::is_same_v<T, void>) {
        if (size == 1 && n == 1 && !options.Timeout) {
            return std::move(futures[0]);
        }
    }
    using TResultHolder = NYT::NDetail::TFutureCombinerResultHolder<T>;
    return New<NYT::NDetail::TAnyNFutureCombiner<T, TResultHolder>>(std::move(futures), n, /*skipErrors*/ true, options.CancelInputOnShortcut)
        ->Run(options);
}

template <class T>
TFuture<std::vector<TErrorOr<T>>> AnyNSet(
    std::vector<TFuture<T>> futures,
    int n,
    TFutureCombinerOptions options)
{
    using TResultHolder = NYT::NDetail::TFutureCombinerResultHolder<TErrorOr<T>>;
    return New<NYT::NDetail::TAnyNFutureCombiner<T, TResultHolder>>(std::move(futures), n, /*skipErrors*/ false, options.CancelInputOnShortcut)
        ->Run(options);
}

////////////////////////////////////////////////////////////////////////////////

namespace NDetail {

template <class T>
class TCancelableBoundedConcurrencyRunner
    : public TRefCounted
{
public:
    TCancelableBoundedConcurrencyRunner(
        std::vector<TCallback<TFuture<T>()>> callbacks,
        int concurrencyLimit,
        bool failOnError = false)
        : Callbacks_(std::move(callbacks))
        , ConcurrencyLimit_(concurrencyLimit)
        , Futures_(Callbacks_.size(), OKFuture)
        , Results_(Callbacks_.size())
        , CurrentIndex_(std::min<int>(ConcurrencyLimit_, std::ssize(Callbacks_)))
        , FailOnFirstError_(failOnError)
    { }

    TFuture<std::vector<TErrorOr<T>>> Run()
    {
        if (Callbacks_.empty()) {
            return MakeFuture(std::vector<TErrorOr<T>>());
        }

        // No need to acquire SpinLock here.
        auto startImmediatelyCount = CurrentIndex_;

        RunCallback(0);
        for (int index = 1; index < startImmediatelyCount; ++index) {
            {
                auto guard = Guard(SpinLock_);
                if (Error_) {
                    break;
                }
            }
            RunCallback(index);
        }

        Promise_.OnCanceled(BIND_NO_PROPAGATE(&TCancelableBoundedConcurrencyRunner::OnCanceled, MakeWeak(this)));

        return Promise_;
    }

private:
    const std::vector<TCallback<TFuture<T>()>> Callbacks_;
    const int ConcurrencyLimit_;
    const TPromise<std::vector<TErrorOr<T>>> Promise_ = NewPromise<std::vector<TErrorOr<T>>>();

    YT_DECLARE_SPIN_LOCK(TSpinLock, SpinLock_);
    std::optional<TError> Error_;
    std::vector<TFuture<void>> Futures_;
    std::vector<TErrorOr<T>> Results_;
    int CurrentIndex_;
    int FinishedCount_ = 0;
    const bool FailOnFirstError_ = false;


    void RunCallback(int index)
    {
        // ORD-2002: Avoid calling OnResult directly to prevent unbounded
        // recursive chains like RunCallback -> OnResult -> RunCallback...
        while (true) {
            auto future = Callbacks_[index]();
            if (!future.IsSet()) {
                {
                    auto guard = Guard(SpinLock_);
                    if (Error_) {
                        guard.Release();
                        future.Cancel(*Error_);
                        return;
                    }

                    Futures_[index] = future.template As<void>();
                }

                future.Subscribe(
                    BIND_NO_PROPAGATE(&TCancelableBoundedConcurrencyRunner::OnResult, MakeStrong(this), index)
                        // NB: Sync invoker protects from unbounded recursion.
                        .Via(GetSyncInvoker()));
                break;
            }

            auto suggestedIndex = HandleResultAndSuggestNextIndex(index, std::move(future.GetOrCrash()));
            if (!suggestedIndex) {
                break;
            }

            index = *suggestedIndex;
        }
    }

    [[nodiscard]]
    std::optional<int> HandleResultAndSuggestNextIndex(int index, const TErrorOr<T>& result)
    {
        if (FailOnFirstError_ && !result.IsOK()) {
            OnError(result);
            return std::nullopt;
        }

        int newIndex;
        int finishedCount;
        {
            auto guard = Guard(SpinLock_);
            if (Error_) {
                return std::nullopt;
            }

            newIndex = CurrentIndex_++;
            finishedCount = ++FinishedCount_;
            Results_[index] = result;
        }

        if (finishedCount == std::ssize(Callbacks_)) {
            Promise_.TrySet(Results_);
        }

        return newIndex < std::ssize(Callbacks_) ? std::optional(newIndex) : std::nullopt;
    }

    void OnResult(int index, const TErrorOr<T>& result)
    {
        if (auto suggestedIndex = HandleResultAndSuggestNextIndex(index, result)) {
            RunCallback(*suggestedIndex);
        }
    }

    void OnError(const TError& error)
    {
        {
            auto guard = Guard(SpinLock_);
            if (Error_) {
                return;
            }
            Error_ = error;
        }

        // NB: Setting of Error_ disallows modification of CurrentIndex_ and Futures_.
        for (int index = 0; index < std::min<int>(ssize(Futures_), CurrentIndex_); ++index) {
            Futures_[index].Cancel(error);
        }

        Promise_.TrySet(error);
    }

    void OnCanceled(const TError& error)
    {
        auto wrappedError = TError(NYT::EErrorCode::Canceled, "Canceled")
            .With(error);

        OnError(wrappedError);
    }
};

template <class T>
class TBoundedConcurrencyRunner
    : public TRefCounted
{
public:
    TBoundedConcurrencyRunner(
        std::vector<TCallback<TFuture<T>()>> callbacks,
        int concurrencyLimit)
        : Callbacks_(std::move(callbacks))
        , ConcurrencyLimit_(concurrencyLimit)
        , Results_(Callbacks_.size())
    { }

    TFuture<std::vector<TErrorOr<T>>> Run()
    {
        if (Callbacks_.empty()) {
            return MakeFuture(std::vector<TErrorOr<T>>());
        }
        int startImmediatelyCount = std::min<int>(ConcurrencyLimit_, std::ssize(Callbacks_));
        CurrentIndex_ = startImmediatelyCount;
        for (int index = 0; index < startImmediatelyCount; ++index) {
            RunCallback(index);
        }
        return Promise_;
    }

private:
    const std::vector<TCallback<TFuture<T>()>> Callbacks_;
    const int ConcurrencyLimit_;
    const TPromise<std::vector<TErrorOr<T>>> Promise_ = NewPromise<std::vector<TErrorOr<T>>>();

    std::vector<TErrorOr<T>> Results_;
    std::atomic<int> CurrentIndex_;
    std::atomic<int> FinishedCount_ = 0;

    void RunCallback(int index)
    {
        // ORD-2002: Avoid calling OnResult directly to prevent unbounded
        // recursive chains like RunCallback -> OnResult -> RunCallback...
        while (true) {
            auto future = Callbacks_[index]();
            if (!future.IsSet()) {
                future.Subscribe(
                    BIND_NO_PROPAGATE(&TBoundedConcurrencyRunner::OnResult, MakeStrong(this), index)
                        // NB: Sync invoker protects from unbounded recursion.
                        .Via(GetSyncInvoker()));
                break;
            }

            auto suggestedIndex = HandleResultAndSuggestNextIndex(index, future.GetOrCrash());
            if (!suggestedIndex) {
                break;
            }

            index = *suggestedIndex;
        }
    }

    [[nodiscard]]
    std::optional<int> HandleResultAndSuggestNextIndex(int index, const TErrorOr<T>& result)
    {
        Results_[index] = result;

        int newIndex = CurrentIndex_++;
        if (++FinishedCount_ == std::ssize(Callbacks_)) {
            Promise_.Set(Results_);
        }

        return newIndex < std::ssize(Callbacks_) ? std::optional(newIndex) : std::nullopt;
    }

    void OnResult(int index, const TErrorOr<T>& result)
    {
        if (auto suggestedIndex = HandleResultAndSuggestNextIndex(index, result)) {
            RunCallback(*suggestedIndex);
        }
    }
};

} // namespace NDetail

template <class T>
TFuture<std::vector<TErrorOr<T>>> RunWithBoundedConcurrency(
    std::vector<TCallback<TFuture<T>()>> callbacks,
    int concurrencyLimit)
{
    YT_VERIFY(concurrencyLimit >= 0);
    return New<NYT::NDetail::TBoundedConcurrencyRunner<T>>(std::move(callbacks), concurrencyLimit)
        ->Run();
}

template <class T>
TFuture<std::vector<TErrorOr<T>>> CancelableRunWithBoundedConcurrency(
    std::vector<TCallback<TFuture<T>()>> callbacks,
    int concurrencyLimit,
    bool failOnError)
{
    YT_VERIFY(concurrencyLimit >= 0);
    return New<NYT::NDetail::TCancelableBoundedConcurrencyRunner<T>>(std::move(callbacks), concurrencyLimit, failOnError)
        ->Run();
}

template <class T>
TFuture<std::vector<TErrorOr<T>>> RunWithAllSucceededBoundedConcurrency(
    std::vector<TCallback<TFuture<T>()>> callbacks,
    int concurrencyLimit)
{
    YT_VERIFY(concurrencyLimit >= 0);
    return New<NYT::NDetail::TCancelableBoundedConcurrencyRunner<T>>(std::move(callbacks), concurrencyLimit, true)
        ->Run();
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT

//! A hasher for TFuture.
template <class T>
struct THash<NYT::TFuture<T>>
{
    size_t operator()(const NYT::TFuture<T>& future) const
    {
        return THash<NYT::TIntrusivePtr<NYT::NDetail::TFutureState<T>>>()(future.Impl_);
    }
};

//! A hasher for TPromise.
template <class T>
struct THash<NYT::TPromise<T>>
{
    size_t operator()(const NYT::TPromise<T>& promise) const
    {
        return THash<NYT::TIntrusivePtr<NYT::NDetail::TPromiseState<T>>>()(promise.Impl_);
    }
};
