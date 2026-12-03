#pragma once

#include <ydb/core/tx/columnshard/engines/defs.h>
#include <ydb/core/tx/columnshard/subscriber/abstract/events/event.h>

namespace NKikimr::NColumnShard::NSubscriber {

class TEventWriteOperationCompleted: public ISubscriptionEvent {
public:
    using TId = NOlap::TOperationWriteId;
    static constexpr EEventType EventType = EEventType::WriteOperationCompleted;

    explicit TEventWriteOperationCompleted(TId id)
        : ISubscriptionEvent(EventType)
        , Id(id)
    {
    }

    TId GetId() const {
        return Id;
    }

private:
    const TId Id;

    TString DoDebugString() const override {
        return "write_id=" + std::to_string(ui64(Id));
    }
};

}   // namespace NKikimr::NColumnShard::NSubscriber
