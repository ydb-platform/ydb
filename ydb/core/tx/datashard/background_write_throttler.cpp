#include "background_write_throttler.h"

#include <ydb/core/base/appdata_fwd.h>
#include <ydb/core/base/feature_flags.h>

namespace NKikimr::NDataShard {
using namespace NKqp::NScheduler;

namespace {
constexpr auto Slice = TDuration::MilliSeconds(10);
}

TBackgroundWriteThrottler::TBackgroundWriteThrottler(TSchedulableReadFactory* factory, TString databaseId)
    : Factory(factory)
    , DatabaseId(std::move(databaseId))
{}

void TBackgroundWriteThrottler::Refresh() {
    Y_ENSURE(!Reserved);
    const auto* app = AppData();
    const auto& scheduler = app->KqpComputeScheduler;
    std::optional<ui64> limit;
    if (Factory && app->FeatureFlags.GetEnableDataShardBackgroundWriteThrottling() && scheduler && scheduler->IsEnabled()) {
        limit = scheduler->GetPoolReadLimitMs(DatabaseId, BackgroundWritePoolName);
    }
    if (limit != LimitMs) {
        Quota.reset();
        LimitMs = limit;
    }
    if (limit && !Quota) {
        Quota = Factory->Get(DatabaseId, BackgroundWritePoolName);
    }
}

TBackgroundWriteThrottler::TResult TBackgroundWriteThrottler::TryBegin() {
    Refresh();
    if (!Quota) {
        return TGo{};
    }
    if (Quota->TryConsumeQuota(Slice)) {
        Reserved = true;
        return TGo{};
    }
    if (auto delay = Quota->EstimateQuotaDelay(Slice)) {
        return TDelay{*delay};
    }
    return TAbort{};
}

TBackgroundWriteThrottler::TResult TBackgroundWriteThrottler::Check() {
    auto result = TryBegin();
    End(0);
    return result;
}

void TBackgroundWriteThrottler::ForceBegin() {
    Refresh();
    Reserved = Quota && Quota->ForceConsumeQuota(Slice);
}

void TBackgroundWriteThrottler::End(NHPTimer::STime cycles) {
    if (Reserved) {
        Quota->ReturnWriteQuota(cycles);
        Reserved = false;
    }
}

}
