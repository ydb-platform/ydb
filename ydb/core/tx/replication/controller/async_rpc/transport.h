#pragma once

#include <ydb/core/base/tablet_pipecache.h>
#include <ydb/library/actors/async/async.h>
#include <ydb/library/actors/async/sleep.h>
#include <ydb/library/actors/async/task_group.h>
#include <ydb/library/actors/async/wait_for_event.h>
#include <ydb/library/actors/core/actor.h>
#include <ydb/library/actors/core/events.h>

#include <util/datetime/base.h>
#include <util/generic/ptr.h>

#include <utility>
#include <variant>

namespace NKikimr::NReplication::NController::NAsyncRpc {

struct TDeliveryProblem {
};

template <typename TValue>
using TTransportResult = std::variant<TValue, TDeliveryProblem>;

template <typename TFirst, typename TSecond>
using TTransportOneOfResult = std::variant<TFirst, TSecond, TDeliveryProblem>;

template <typename TReplyEvent>
NActors::async<TTransportResult<typename TReplyEvent::TPtr>> CallLocalActor(
    NActors::TActorId recipient,
    THolder<NActors::IEventBase> request,
    ui32 flags = 0)
{
    const NActors::TActorId selfId = NActors::TActivationContext::AsActorContext().SelfID;
    NActors::TActivationContext::Send(new NActors::IEventHandle(
        recipient,
        selfId,
        request.Release(),
        flags,
        0));

    using TResult = TTransportResult<typename TReplyEvent::TPtr>;
    co_return co_await NActors::WithTaskGroup<TResult>(
        [](NActors::TTaskGroup<TResult>& group) -> NActors::async<TResult> {
            group.Add([]() -> NActors::async<TResult> {
                auto reply = co_await NActors::ActorWaitForEvent<TReplyEvent>(0);
                co_return TResult(std::move(reply));
            });
            group.Add([]() -> NActors::async<TResult> {
                co_await NActors::ActorWaitForEvent<NActors::TEvents::TEvUndelivered>(0);
                co_return TResult(TDeliveryProblem{});
            });
            co_return co_await group.Next();
        });
}

template <typename TReplyEvent>
NActors::async<TTransportResult<typename TReplyEvent::TPtr>> CallPipeCache(
    NActors::TActorId pipeCacheId,
    ui64 tabletId,
    THolder<NActors::IEventBase> request,
    bool subscribe = true)
{
    const NActors::TActorId selfId = NActors::TActivationContext::AsActorContext().SelfID;
    NActors::TActivationContext::Send(new NActors::IEventHandle(
        pipeCacheId,
        selfId,
        new TEvPipeCache::TEvForward(request.Release(), tabletId, subscribe),
        0,
        0));

    using TResult = TTransportResult<typename TReplyEvent::TPtr>;
    co_return co_await NActors::WithTaskGroup<TResult>(
        [tabletId](NActors::TTaskGroup<TResult>& group) -> NActors::async<TResult> {
            group.Add([]() -> NActors::async<TResult> {
                auto reply = co_await NActors::ActorWaitForEvent<TReplyEvent>(0);
                co_return TResult(std::move(reply));
            });
            group.Add([tabletId]() -> NActors::async<TResult> {
                for (;;) {
                    auto problem = co_await NActors::ActorWaitForEvent<TEvPipeCache::TEvDeliveryProblem>(0);
                    if (problem->Get()->TabletId == tabletId) {
                        co_return TResult(TDeliveryProblem{});
                    }
                }
            });
            group.Add([]() -> NActors::async<TResult> {
                co_await NActors::ActorWaitForEvent<NActors::TEvents::TEvUndelivered>(0);
                co_return TResult(TDeliveryProblem{});
            });
            co_return co_await group.Next();
        });
}

template <typename TFirstReplyEvent, typename TSecondReplyEvent>
NActors::async<TTransportOneOfResult<typename TFirstReplyEvent::TPtr, typename TSecondReplyEvent::TPtr>> CallPipeCacheOneOf(
    NActors::TActorId pipeCacheId,
    ui64 tabletId,
    THolder<NActors::IEventBase> request,
    bool subscribe = true)
{
    const NActors::TActorId selfId = NActors::TActivationContext::AsActorContext().SelfID;
    NActors::TActivationContext::Send(new NActors::IEventHandle(
        pipeCacheId,
        selfId,
        new TEvPipeCache::TEvForward(request.Release(), tabletId, subscribe),
        0,
        0));

    using TResult = TTransportOneOfResult<typename TFirstReplyEvent::TPtr, typename TSecondReplyEvent::TPtr>;
    co_return co_await NActors::WithTaskGroup<TResult>(
        [tabletId](NActors::TTaskGroup<TResult>& group) -> NActors::async<TResult> {
            group.Add([]() -> NActors::async<TResult> {
                auto reply = co_await NActors::ActorWaitForEvent<TFirstReplyEvent>(0);
                co_return TResult(std::move(reply));
            });
            group.Add([]() -> NActors::async<TResult> {
                auto reply = co_await NActors::ActorWaitForEvent<TSecondReplyEvent>(0);
                co_return TResult(std::move(reply));
            });
            group.Add([tabletId]() -> NActors::async<TResult> {
                for (;;) {
                    auto problem = co_await NActors::ActorWaitForEvent<TEvPipeCache::TEvDeliveryProblem>(0);
                    if (problem->Get()->TabletId == tabletId) {
                        co_return TResult(TDeliveryProblem{});
                    }
                }
            });
            group.Add([]() -> NActors::async<TResult> {
                co_await NActors::ActorWaitForEvent<NActors::TEvents::TEvUndelivered>(0);
                co_return TResult(TDeliveryProblem{});
            });
            co_return co_await group.Next();
        });
}

inline NActors::async<void> SleepOrWakeup(TDuration delay) {
    co_await NActors::WithTaskGroup([delay](NActors::TTaskGroup<>& group) -> NActors::async<void> {
        group.Add([delay]() -> NActors::async<void> {
            co_await NActors::AsyncSleepFor(delay);
        });
        group.Add([]() -> NActors::async<void> {
            co_await NActors::ActorWaitForEvent<NActors::TEvents::TEvWakeup>(0);
        });
        co_await group.Next();
    });
}

}
