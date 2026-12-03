#pragma once
#include <ydb/core/tx/columnshard/subscriber/abstract/events/event.h>

namespace NKikimr::NColumnShard::NSubscriber {

class TEventTxCompleted: public ISubscriptionEvent {
private:
    using TBase = ISubscriptionEvent;
    YDB_READONLY_DEF(ui64, TxId);
    virtual TString DoDebugString() const override;

public:
    using TId = ui64;
    static constexpr EEventType EventType = EEventType::TxCompleted;

    TEventTxCompleted(const ui64 txId)
        : TBase(EventType)
        , TxId(txId)
    {
    }

    ui64 GetId() const {
        return TxId;
    }
};

}   //namespace NKikimr::NColumnShard::NSubscriber
