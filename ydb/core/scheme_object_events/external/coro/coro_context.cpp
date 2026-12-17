#include "coro_context.h"

namespace NKikimr::NSchemeObjectEvents {

TCoroRuntime::TCoroRuntime(TCoroActorBase& actor)
    : Actor(actor)
{
}

NActors::TActorIdentity TCoroRuntime::GetSelfIdentity() const {
    return Actor.GetSelfIdentity();
}

NActors::TActorId TCoroRuntime::GetSelfId() const {
    return Actor.GetSelfIdentity();
}

TMonotonic TCoroRuntime::GetMonotonic() const {
    return Actor.GetMonotonicTime();
}

TInstant TCoroRuntime::GetNow() const {
    return Actor.GetCurrentTime();
}

bool TCoroRuntime::SendEvent(
    const NActors::TActorId& recipient,
    THolder<NActors::IEventBase> event,
    ui32 flags,
    ui64 cookie)
{
    return Actor.SendActorEvent(recipient, std::move(event), flags, cookie);
}

NActors::TActorId TCoroRuntime::RegisterActor(NActors::IActor* actor) {
    return Actor.RegisterChildActor(actor);
}

ui64 TCoroRuntime::AllocateCookie() {
    return NextCookie++;
}

THolder<NActors::IEventHandle> TCoroRuntime::WaitMatchingEvent(
    const std::function<bool(const NActors::IEventHandle&)>& predicate,
    TMonotonic deadline)
{
    return Actor.WaitMatchingEvent(predicate, deadline);
}

void TCoroRuntime::SleepUntil(TMonotonic deadline) {
    Actor.SleepUntil(deadline);
}

TCoroContext::TCoroContext(TCoroRuntime& runtime, TRetryPolicy defaultRetryPolicy)
    : Runtime(&runtime)
    , DefaultRetryPolicy(defaultRetryPolicy)
{
}

TCoroContext::TCoroContext(ICoroAwaitOverride& awaitOverride, TInstant fixedNow, TMonotonic fixedMonotonic)
    : AwaitOverride(&awaitOverride)
    , FixedNow(fixedNow)
    , FixedMonotonic(fixedMonotonic)
{
}

TMonotonic TCoroContext::GetMonotonic() const {
    if (Runtime != nullptr) {
        return Runtime->GetMonotonic();
    }
    return FixedMonotonic;
}

TInstant TCoroContext::GetNow() const {
    if (Runtime != nullptr) {
        return Runtime->GetNow();
    }
    return FixedNow;
}

TCoroActorBase::TCoroActorBase(TRetryPolicy defaultRetryPolicy)
    : TActorCoroImpl(NActors::UsePooledStack<DefaultStackSize>(), true)
    , DefaultRetryPolicy(defaultRetryPolicy)
{
}

void TCoroActorBase::Run() {
    try {
        TCoroRuntime runtime(*this);
        TCoroContext context(runtime, DefaultRetryPolicy);
        ExecuteCoro(context);
    } catch (const TCoroCancelledException&) {
    }
}

bool TCoroActorBase::SendActorEvent(
    const NActors::TActorId& recipient,
    THolder<NActors::IEventBase> event,
    ui32 flags,
    ui64 cookie)
{
    return Send(recipient, std::move(event), flags, cookie);
}

NActors::TActorIdentity TCoroActorBase::GetSelfIdentity() const {
    return SelfActorId;
}

TMonotonic TCoroActorBase::GetMonotonicTime() const {
    return Monotonic();
}

TInstant TCoroActorBase::GetCurrentTime() const {
    return Now();
}

NActors::TActorId TCoroActorBase::RegisterChildActor(NActors::IActor* actor) {
    return RegisterWithSameMailbox(actor);
}

THolder<NActors::IEventHandle> TCoroActorBase::WaitMatchingEvent(
    const std::function<bool(const NActors::IEventHandle&)>& predicate,
    TMonotonic deadline)
{
    for (;;) {
        THolder<NActors::IEventHandle> event = WaitForEvent(deadline);
        if (!event) {
            return nullptr;
        }
        if (event->GetTypeRewrite() == NActors::TEvents::TSystem::PoisonPill) {
            throw TCoroCancelledException();
        }
        if (predicate(*event)) {
            return event;
        }
    }
}

void TCoroActorBase::SleepUntil(TMonotonic deadline) {
    while (Monotonic() < deadline) {
        THolder<NActors::IEventHandle> event = WaitForEvent(deadline);
        if (!event) {
            return;
        }
        if (event->GetTypeRewrite() == NActors::TEvents::TSystem::PoisonPill) {
            throw TCoroCancelledException();
        }
    }
}

}
