#include "skeleton_disk_resource_publisher.h"
#include "skeleton_disk_resource_window.h"

#include <ydb/core/blobstorage/vdisk/common/vdisk_context.h>
#include <ydb/library/actors/core/actor_bootstrapped.h>
#include <ydb/library/actors/core/hfunc.h>

#include <optional>

namespace NKikimr {

class TDiskResourcePublisher final : public TActorBootstrapped<TDiskResourcePublisher> {
    static constexpr TDuration ReportInterval = TDuration::Seconds(5);

    const TIntrusivePtr<TVDiskContext> VCtx;
    const TDuration Interval;
    const bool PublishResourceValues;
    TVDiskResourceWindow Window;
    std::optional<TMonotonic> LastSampleTime;
    TMonotonic NextReport;

public:
    TDiskResourcePublisher(TIntrusivePtr<TVDiskContext> vctx, TDuration interval, bool publishResourceValues)
        : VCtx(std::move(vctx))
        , Interval(interval)
        , PublishResourceValues(publishResourceValues)
        , Window(interval * 3)
        , NextReport(TMonotonic::Zero())
    {}

    void Bootstrap() {
        Become(&TThis::StateWork);
        Publish();
    }

private:
    void Publish() {
        const TMonotonic now = TActivationContext::Monotonic();
        if (!LastSampleTime || now > *LastSampleTime) {
            Sample(now);
        }
        Schedule(Interval, NActors::NewEvent<TEvents::TEvWakeup>());
    }

    void Sample(TMonotonic now) {
        TBsCostTracker& tracker = *VCtx->CostTracker;
        const auto [costNs, greenNs, redNs] = tracker.TakeResourceCounters();
        const TDuration elapsed = now - LastSampleTime.value_or(now);
        LastSampleTime = now;
        if (!PublishResourceValues) {
            return;
        }
        const bool valid = Window.Observe({now, elapsed, tracker.GetDiskResourceAvailable(), costNs, greenNs, redNs});
        if (!valid || now < NextReport) {
            return;
        }
        if (std::optional<TVDiskResourceValues> metrics = Window.Summarize()) {
            metrics->ObservedAtUs = TActivationContext::Now().MicroSeconds();
            tracker.PublishDiskResourceValues(*metrics);
            NextReport = now + ReportInterval;
        }
    }

    STRICT_STFUNC(StateWork,
        cFunc(TEvents::TSystem::Wakeup, Publish);
        cFunc(TEvents::TSystem::Poison, PassAway);
    )
};

IActor* CreateDiskResourcePublisher(TIntrusivePtr<TVDiskContext> vctx, TDuration interval, bool publishResourceValues) {
    return new TDiskResourcePublisher(std::move(vctx), interval, publishResourceValues);
}

} // namespace NKikimr
