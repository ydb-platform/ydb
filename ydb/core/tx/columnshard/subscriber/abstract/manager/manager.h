#pragma once
#include <ydb/core/tx/columnshard/subscriber/abstract/events/event.h>
#include <ydb/core/tx/columnshard/subscriber/abstract/subscriber/subscriber.h>

#include <ydb/library/actors/core/log.h>

#include <util/generic/hash.h>

#include <vector>

namespace NKikimr::NColumnShard::NSubscriber {

class TManager {
private:
    class TSharedPtrHashContainer {
    private:
        std::shared_ptr<ISubscriber> Object;

    public:
        TSharedPtrHashContainer(const std::shared_ptr<ISubscriber>& obj)
            : Object(obj)
        {
        }

        TSharedPtrHashContainer() {
            YDB_LOG_VERIFY(!!Object);
        }

        ISubscriber* operator->() const {
            return Object.get();
        }

        explicit operator size_t() const {
            return (size_t)Object.get();
        }

        bool operator==(const TSharedPtrHashContainer& object) const {
            return Object == object.Object;
        }
    };

    TColumnShard& Owner;
    THashMap<EEventType, THashSet<TSharedPtrHashContainer>> Subscribers;

    void RemoveSubscriber(const TSharedPtrHashContainer& subscriber) {
        for (const auto type : subscriber->GetEventTypes()) {
            auto it = Subscribers.find(type);
            if (it != Subscribers.end() && it->second.erase(subscriber) && it->second.empty()) {
                Subscribers.erase(it);
            }
        }
    }

public:
    TManager(TColumnShard& owner)
        : Owner(owner)
    {
    }

    void RegisterSubscriber(const std::shared_ptr<ISubscriber>& s) {
        for (auto&& et : s->GetEventTypes()) {
            YDB_LOG_VERIFY(Subscribers[et].emplace(s).second);
        }
    }

    void UnregisterSubscriber(const std::shared_ptr<ISubscriber>& subscriber) {
        RemoveSubscriber(subscriber);
    }

    bool HasSubscribers(EEventType type) const {
        return Subscribers.contains(type);
    }

    void OnEvent(const std::shared_ptr<ISubscriptionEvent>& ev) {
        auto it = Subscribers.find(ev->GetType());
        if (it == Subscribers.end()) {
            YDB_LOG_TRACE_COMP(NKikimrServices::TX_COLUMNSHARD, "",
                {"event", "on_event_subscriber_skipped"},
                {"eventType", ev->GetType()},
                {"details", ev->DebugString()});
            return;
        } else {
            YDB_LOG_INFO_COMP(NKikimrServices::TX_COLUMNSHARD, "",
                {"event", "on_event_subscriber"},
                {"eventType", ev->GetType()},
                {"details", ev->DebugString()});
        }
        std::vector<TSharedPtrHashContainer> toRemove;
        for (auto&& i : it->second) {
            i->OnEvent(ev, Owner);
            if (i->IsFinished()) {
                toRemove.emplace_back(i);
            }
        }

        for (auto&& i : toRemove) {
            RemoveSubscriber(i);
        }
    }
};
}   // namespace NKikimr::NColumnShard::NSubscriber
