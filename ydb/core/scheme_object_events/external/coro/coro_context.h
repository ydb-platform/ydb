#pragma once

#include "retry_policy.h"

#include <ydb/core/scheme_object_events/models/result.h>

#include <ydb/library/actors/core/actor_coroutine.h>
#include <ydb/library/actors/core/events.h>

#include <util/generic/ptr.h>
#include <util/generic/strbuf.h>
#include <util/generic/yexception.h>
#include <util/string/builder.h>
#include <util/system/yassert.h>

#include <concepts>
#include <functional>
#include <optional>
#include <typeindex>
#include <typeinfo>
#include <utility>

namespace NKikimr::NSchemeObjectEvents {

class TCoroCancelledException : public yexception {
};

class TCoroActorBase;

class TCoroRuntime {
public:
    explicit TCoroRuntime(TCoroActorBase& actor);

    NActors::TActorIdentity GetSelfIdentity() const;
    NActors::TActorId GetSelfId() const;
    TMonotonic GetMonotonic() const;
    TInstant GetNow() const;

    bool SendEvent(
        const NActors::TActorId& recipient,
        THolder<NActors::IEventBase> event,
        ui32 flags = 0,
        ui64 cookie = 0);

    NActors::TActorId RegisterActor(NActors::IActor* actor);
    ui64 AllocateCookie();

    THolder<NActors::IEventHandle> WaitMatchingEvent(
        const std::function<bool(const NActors::IEventHandle&)>& predicate,
        TMonotonic deadline);

    template <typename TEvent>
    THolder<typename TEvent::THandle> WaitForReply(ui64 cookie, TMonotonic deadline) {
        auto handle = WaitMatchingEvent(
            [cookie](const NActors::IEventHandle& event) {
                return event.GetTypeRewrite() == TEvent::EventType && event.Cookie == cookie;
            },
            deadline);
        return THolder<typename TEvent::THandle>(
            static_cast<typename TEvent::THandle*>(handle ? handle.Release() : nullptr));
    }

    void SleepUntil(TMonotonic deadline);

private:
    TCoroActorBase& Actor;
    ui64 NextCookie = 1;
};

template <typename TAction>
concept CCoroAction = requires(
    const typename TAction::TRequest& request,
    TCoroRuntime& runtime,
    const TRetryPolicy& retryPolicy)
{
    typename TAction::TRequest;
    typename TAction::TResponse;
    typename TAction::TResult;
    { TAction::Name } -> std::convertible_to<TStringBuf>;
    { TAction::ExecuteAction(request, runtime, retryPolicy) } -> std::same_as<typename TAction::TResult>;
};

class ICoroAwaitOverride {
public:
    virtual ~ICoroAwaitOverride() = default;
    virtual bool TryExecuteAction(
        std::type_index actionType,
        const void* requestPtr,
        void* optionalResultOut) = 0;
};

class TCoroContext {
public:
    explicit TCoroContext(TCoroRuntime& runtime, TRetryPolicy defaultRetryPolicy = {});

    template <CCoroAction TAction>
    [[nodiscard]] typename TAction::TResult Await(
        const typename TAction::TRequest& request,
        std::optional<TRetryPolicy> retryPolicy = std::nullopt)
    {
        if (AwaitOverride != nullptr) {
            std::optional<typename TAction::TResult> overriddenResult;
            if (AwaitOverride->TryExecuteAction(typeid(TAction), &request, &overriddenResult)
                && overriddenResult.has_value())
            {
                return std::move(*overriddenResult);
            }
            return TError{
                .Reason = TStringBuilder() << "Unexpected coroutine action in test: " << TAction::Name,
                .Retriable = false,
            };
        }
        Y_ABORT_UNLESS(Runtime != nullptr);
        return TAction::ExecuteAction(request, *Runtime, retryPolicy.value_or(DefaultRetryPolicy));
    }

    TMonotonic GetMonotonic() const;
    TInstant GetNow() const;

protected:
    TCoroContext(ICoroAwaitOverride& awaitOverride, TInstant fixedNow, TMonotonic fixedMonotonic);

private:
    TCoroRuntime* Runtime = nullptr;
    ICoroAwaitOverride* AwaitOverride = nullptr;
    TRetryPolicy DefaultRetryPolicy;
    TInstant FixedNow;
    TMonotonic FixedMonotonic;
};

class TCoroActorBase : public NActors::TActorCoroImpl {
public:
    static constexpr ui32 DefaultStackSize = 64u * 1024u;

    explicit TCoroActorBase(TRetryPolicy defaultRetryPolicy = {});

    void Run() override final;

protected:
    virtual void ExecuteCoro(TCoroContext& context) = 0;

    bool SendActorEvent(
        const NActors::TActorId& recipient,
        THolder<NActors::IEventBase> event,
        ui32 flags = 0,
        ui64 cookie = 0);

private:
    friend class TCoroRuntime;

    NActors::TActorIdentity GetSelfIdentity() const;
    TMonotonic GetMonotonicTime() const;
    TInstant GetCurrentTime() const;
    NActors::TActorId RegisterChildActor(NActors::IActor* actor);
    THolder<NActors::IEventHandle> WaitMatchingEvent(
        const std::function<bool(const NActors::IEventHandle&)>& predicate,
        TMonotonic deadline);
    void SleepUntil(TMonotonic deadline);

    TRetryPolicy DefaultRetryPolicy;
};

}
