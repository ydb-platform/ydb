#pragma once

#include <ydb/core/scheme_object_events/models/proto/events.pb.h>

#include <concepts>
#include <type_traits>
#include <utility>

namespace NKikimr::NSchemeObjectEvents {

template <typename TPayload>
struct TEventPayloadTraits;

template <>
struct TEventPayloadTraits<NKikimrSchemeObjectEvents::TResyncRequired> {
    static constexpr NKikimrSchemeObjectEvents::EEventType EventType =
        NKikimrSchemeObjectEvents::EVENT_TYPE_RESYNC_REQUIRED;
    static constexpr NKikimrSchemeObjectEvents::EEntityKind EntityKind =
        NKikimrSchemeObjectEvents::ENTITY_KIND_DATABASE;

    static void AssignPayload(
        NKikimrSchemeObjectEvents::TEvent& event,
        NKikimrSchemeObjectEvents::TResyncRequired&& payload)
    {
        *event.MutableResyncRequired() = std::move(payload);
    }
};

template <>
struct TEventPayloadTraits<NKikimrSchemeObjectEvents::TResourcePoolAltered> {
    static constexpr NKikimrSchemeObjectEvents::EEventType EventType =
        NKikimrSchemeObjectEvents::EVENT_TYPE_RESOURCE_POOL_ALTERED;
    static constexpr NKikimrSchemeObjectEvents::EEntityKind EntityKind =
        NKikimrSchemeObjectEvents::ENTITY_KIND_RESOURCE_POOL;

    static void AssignPayload(
        NKikimrSchemeObjectEvents::TEvent& event,
        NKikimrSchemeObjectEvents::TResourcePoolAltered&& payload)
    {
        *event.MutableResourcePoolAltered() = std::move(payload);
    }
};

template <>
struct TEventPayloadTraits<NKikimrSchemeObjectEvents::TTableMoved> {
    static constexpr NKikimrSchemeObjectEvents::EEventType EventType =
        NKikimrSchemeObjectEvents::EVENT_TYPE_TABLE_MOVED;
    static constexpr NKikimrSchemeObjectEvents::EEntityKind EntityKind =
        NKikimrSchemeObjectEvents::ENTITY_KIND_TABLE;

    static void AssignPayload(
        NKikimrSchemeObjectEvents::TEvent& event,
        NKikimrSchemeObjectEvents::TTableMoved&& payload)
    {
        *event.MutableTableMoved() = std::move(payload);
    }
};

template <>
struct TEventPayloadTraits<NKikimrSchemeObjectEvents::TLoginAltered> {
    static constexpr NKikimrSchemeObjectEvents::EEventType EventType =
        NKikimrSchemeObjectEvents::EVENT_TYPE_LOGIN_ALTERED;
    static constexpr NKikimrSchemeObjectEvents::EEntityKind EntityKind =
        NKikimrSchemeObjectEvents::ENTITY_KIND_LOGIN;

    static void AssignPayload(
        NKikimrSchemeObjectEvents::TEvent& event,
        NKikimrSchemeObjectEvents::TLoginAltered&& payload)
    {
        *event.MutableLoginAltered() = std::move(payload);
    }
};

template <typename TPayload>
concept CEventPayload = requires(NKikimrSchemeObjectEvents::TEvent& event, TPayload&& payload) {
    { TEventPayloadTraits<std::remove_cvref_t<TPayload>>::EventType }
        -> std::convertible_to<NKikimrSchemeObjectEvents::EEventType>;
    { TEventPayloadTraits<std::remove_cvref_t<TPayload>>::EntityKind }
        -> std::convertible_to<NKikimrSchemeObjectEvents::EEntityKind>;
    { TEventPayloadTraits<std::remove_cvref_t<TPayload>>::AssignPayload(event, std::move(payload)) }
        -> std::same_as<void>;
};

}
