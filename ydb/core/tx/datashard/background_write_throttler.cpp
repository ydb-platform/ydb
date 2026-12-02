#include "background_write_throttler.h"

#include <ydb/core/base/appdata_fwd.h>
#include <ydb/core/base/feature_flags.h>
#include <ydb/core/kqp/runtime/scheduler/kqp_schedulable_read.h>

namespace NKikimr::NDataShard {
using namespace NKqp::NScheduler;

namespace {
constexpr auto Slice = TDuration::MilliSeconds(10);
}

TBackgroundWriteThrottler::TQuota::TQuota(TSchedulableReadPtr handle)
    : Handle(std::move(handle))
{}

TBackgroundWriteThrottler::TQuota TBackgroundWriteThrottler::TQuota::Acquire(const TSchedulableReadFactory& factory, const TString& databaseId) {
    return TQuota(factory.Get(databaseId, BackgroundWritePoolName));
}

bool TBackgroundWriteThrottler::TQuota::TryReserve() const {
    return Handle && Handle->TryConsumeQuota(Slice);
}

bool TBackgroundWriteThrottler::TQuota::ForceReserve() const {
    return Handle && Handle->ForceConsumeQuota(Slice);
}

TMaybe<TDuration> TBackgroundWriteThrottler::TQuota::EstimateDelay() const {
    return Handle ? Handle->EstimateQuotaDelay(Slice) : Nothing();
}

void TBackgroundWriteThrottler::TQuota::ReturnQuota(NHPTimer::STime cycles) const {
    if (Handle) {
        Handle->ReturnWriteQuota(cycles);
    }
}

TBackgroundWriteThrottler::TBackgroundWriteThrottler(TSchedulableReadFactory* factory, TString databaseId)
    : Factory(factory)
    , DatabaseId(std::move(databaseId))
{}

TBackgroundWriteThrottler::TQuota TBackgroundWriteThrottler::GetQuota() const {
    const auto* app = AppData();
    const auto& scheduler = app->KqpComputeScheduler;
    if (Factory && app->FeatureFlags.GetEnableDataShardBackgroundWriteThrottling() && scheduler && scheduler->IsEnabled()
        && scheduler->GetPoolReadLimitMs(DatabaseId, BackgroundWritePoolName).has_value()) {
        return TQuota::Acquire(*Factory, DatabaseId);
    }
    return {};
}

TBackgroundWriteThrottler::TResult TBackgroundWriteThrottler::TryBegin() const {
    auto quota = GetQuota();
    if (!quota) {
        return TGo{};
    }
    if (quota.TryReserve()) {
        return TGo{std::move(quota)};
    }
    if (auto delay = quota.EstimateDelay()) {
        return TDelay{*delay, std::move(quota)};
    }
    return TAbort{};
}

TBackgroundWriteThrottler::TResult TBackgroundWriteThrottler::Check() const {
    auto result = TryBegin();
    if (auto* go = std::get_if<TGo>(&result)) {
        go->Quota.ReturnQuota(0);
    }
    return result;
}

TBackgroundWriteThrottler::TGo TBackgroundWriteThrottler::ForceBegin() const {
    auto quota = GetQuota();
    if (quota.ForceReserve()) {
        return TGo{std::move(quota)};
    }
    return {};
}

}
