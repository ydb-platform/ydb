#pragma once

#include <ydb/core/tx/columnshard/subscriber/abstract/subscriber/subscriber.h>
#include <ydb/core/tx/columnshard/subscriber/events/tx_completed/event.h>
#include <ydb/core/tx/columnshard/subscriber/events/write_operation_completed.h>

#include <util/generic/hash_set.h>
#include <util/system/yassert.h>

#include <functional>

namespace NKikimr::NColumnShard::NSubscriber {

template <class TEvent>
class TWaitTxs: public ISubscriber {
    THashSet<typename TEvent::TId> Pending;
    std::function<void(TColumnShard&)> OnFinished;

public:
    TWaitTxs(THashSet<typename TEvent::TId> pending, std::function<void(TColumnShard&)> onFinished)
        : Pending(std::move(pending))
        , OnFinished(std::move(onFinished))
    {
        Y_ABORT_UNLESS(!Pending.empty());
    }

    std::set<EEventType> GetEventTypes() const override {
        return { TEvent::EventType };
    }

    bool IsFinished() const override {
        return Pending.empty();
    }

    void OnEvent(const std::shared_ptr<ISubscriptionEvent>& ev, TColumnShard& shard) override {
        Y_ABORT_UNLESS(ev->GetType() == TEvent::EventType);
        const auto& completed = static_cast<const TEvent&>(*ev);
        if (Pending.erase(completed.GetId()) && Pending.empty()) {
            OnFinished(shard);
        }
    }
};

}   // namespace NKikimr::NColumnShard::NSubscriber
