#pragma once

#include <ydb/core/kqp/runtime/scheduler/kqp_schedulable_read.h>

#include <variant>

namespace NKikimr::NDataShard {

class TBackgroundWriteThrottler {
public:
    struct TGo {};
    struct TDelay { TDuration Delay; };
    struct TAbort {};
    using TResult = std::variant<TGo, TDelay, TAbort>;

    TBackgroundWriteThrottler(NKqp::NScheduler::TSchedulableReadFactory* factory, TString databaseId);
    TResult Check();
    TResult TryBegin();
    void ForceBegin();
    void End(NHPTimer::STime cycles);

private:
    void Refresh();
    NKqp::NScheduler::TSchedulableReadFactory* const Factory;
    const TString DatabaseId;
    std::optional<ui64> LimitMs;
    NKqp::NScheduler::TSchedulableReadPtr Quota;
    bool Reserved = false;
};

}
