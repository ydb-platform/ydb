#pragma once

#include <ydb/core/kqp/runtime/scheduler/fwd.h>
#include <util/generic/maybe.h>
#include <util/system/hp_timer.h>

#include <variant>

namespace NKikimr::NDataShard {

class TBackgroundWriteThrottler {
public:
    // Holding a handle expresses demand. A CPU reservation lasts one execution attempt.
    class TQuota {
    public:
        TQuota() = default;
        static TQuota Acquire(const NKqp::NScheduler::TSchedulableReadFactory& factory, const TString& databaseId);

        explicit operator bool() const { return bool(Handle); }
        bool TryReserve() const;
        bool ForceReserve() const;
        TMaybe<TDuration> EstimateDelay() const;
        void ReturnQuota(NHPTimer::STime cycles) const;

    private:
        explicit TQuota(NKqp::NScheduler::TSchedulableReadPtr handle);
        NKqp::NScheduler::TSchedulableReadPtr Handle;
    };

    struct TGo {
        TQuota Quota;
    };
    struct TDelay {
        TDuration Delay;
        TQuota Quota;
    };
    struct TAbort {};
    using TResult = std::variant<TGo, TDelay, TAbort>;

    TBackgroundWriteThrottler(NKqp::NScheduler::TSchedulableReadFactory* factory, TString databaseId);
    TResult Check() const;
    TResult TryBegin() const;
    TGo ForceBegin() const;

private:
    TQuota GetQuota() const;
    NKqp::NScheduler::TSchedulableReadFactory* const Factory;
    const TString DatabaseId;
};

}
