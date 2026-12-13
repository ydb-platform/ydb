#pragma once
#include "initialization.h"

#include <ydb/library/actors/core/monotonic.h>

#include <library/cpp/lwtrace/shuttle.h>

#include <optional>

namespace NKikimr::NColumnShard {

class TStartupTimeline {
private:
    const ui64 TabletId;
    const TCSInitialization& Counters;
    const TMonotonic CreateInstant = TMonotonic::Now();
    std::optional<TMonotonic> ExecutorActivatedInstant;
    TMonotonic TxInitSchemaFinishInstant;
    TMonotonic NormalizationFinishInstant;
    TMonotonic PendingNoTxBlobCleanupFinishInstant;
    TMonotonic TxInitFinishInstant;
    TMonotonic SwitchedToWorkInstant;
    std::optional<TMonotonic> MediatorInitializationStartedAt;
    NLWTrace::TOrbit Orbit;
    NLWTrace::TOrbit MediatorTimeOrbit;
    bool StartupStagesFinished = false;
    bool MediatorForkedFromStartup = false;

    void FinishStartupStages();

    void TraceStageFinished(const TString& stage, const TDuration duration);

public:
    TStartupTimeline(const ui64 tabletId, const TCSInitialization& counters);
    ~TStartupTimeline();

    NLWTrace::TOrbit& MutableOrbit() {
        return Orbit;
    }

    void OnMediatorTimeRegistrationStarted();
    void OnMediatorTimeReady();
    void OnExecutorActivated();
    void OnTxInitSchemaFinished();
    void OnNormalizationFinished();
    void OnPendingNoTxBlobCleanupFinished();
    void OnTxInitFinished();
    void OnSwitchedToWork(const ui64 portionsCount, const bool portionsLoaded);
    void OnAllPortionsLoaded(const ui64 portionsCount, const ui32 batches);
};

}   // namespace NKikimr::NColumnShard
