#pragma once

#include "fwd.h"

#include <library/cpp/time_provider/monotonic.h>

#include <util/generic/yexception.h>
#include <util/system/hp_timer.h>

#include <functional>
#include <optional>

namespace NActors {
    struct TActorId;
}

namespace NKikimr::NKqp::NScheduler {

class TSchedulableBase {
public:
    struct TOptions {
        NHdrf::NDynamic::TQueryPtr Query;
        bool IsSchedulable;
        TTimeProviderPtr TimeProvider = {};
        std::function<ui64()> Random = {};
    };

    explicit TSchedulableBase(const TOptions& options);
    ~TSchedulableBase();

    // TODO: hand out an RAII guard instead of a bare pair,
    //       so that skipping the release becomes impossible to express.
    std::optional<TDuration> TryStartExecution(TMonotonic now);
    // A caller which holds its permit across asynchronous I/O can report the measured worker CPU.
    void StopExecution(std::optional<TDuration> cpuTime = std::nullopt);
    void NotifyResumed(bool byScheduler);
    void RegisterForResume(const NActors::TActorId& actorId);
    void RegisterForResume(std::function<void()> resume);

    const NHdrf::TFullPoolId& GetFullPoolId() const {
        Y_ENSURE(IsAccountable());
        return FullPoolId;
    }

    bool IsAccountable() const {
        return !!SchedulableTask;
    }

    bool IsThrottled() const {
        return Throttled;
    }

    bool IsExecuting() const {
        return Executed;
    }

private:
    bool StartExecution(TMonotonic now);
    TDuration CalculateDelay(TMonotonic now) const;
    void Resume();

    TSchedulableTaskPtr SchedulableTask;
    const NHdrf::TFullPoolId FullPoolId;
    const bool IsSchedulable;
    const TTimeProviderPtr TimeProvider;
    const std::function<ui64()> Random;

    THPTimer Timer;
    TMonotonic StartTime; // injected clock, if set
    bool Executed = false;
    bool Throttled = false;
    bool ForcedResume = false;
    TMonotonic StartThrottle;

    TDuration LastExecutionTime;
    ui64 ExecuteAttempts = 0;
};

using TSchedulableOptions = TSchedulableBase::TOptions;

} // namespace NKikimr::NKqp::NScheduler
