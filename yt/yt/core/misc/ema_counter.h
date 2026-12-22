#pragma once

#include <library/cpp/yt/compact_containers/compact_vector.h>

#include "public.h"

namespace NYT {

////////////////////////////////////////////////////////////////////////////////

//! A typical number of configured time windows.
constexpr int TypicalWindowCount = 2;

template <int WindowCount = TypicalWindowCount>
using TEmaCounterWindowDurations = TCompactVector<TDuration, WindowCount>;

template <int WindowCount = TypicalWindowCount>
using TEmaCounterWindowRates = TCompactVector<double, WindowCount>;

////////////////////////////////////////////////////////////////////////////////

//! A helper structure for maintaining a monotonic counter and
//! estimating its average rate over a set of configured time windows
//! using EMA (exponential moving average) technique.
template <typename T, int WindowCount = TypicalWindowCount>
    requires std::is_arithmetic_v<T>
struct TEmaCounter
{
    //! Current value of the counter.
    T Count = 0;
    //! Last update time.
    std::optional<TInstant> LastTimestamp;
    //! First update time.
    std::optional<TInstant> StartTimestamp;
    //! Rate (measured in units per second) over the last observed interval,
    //! i.e. the total #Count delta divided by the interval duration in seconds.
    //! Updates at the same timestamp contribute to the same interval.
    //! Zero before the first interval or after merging.
    double ImmediateRate = 0.0;
    //! Duration of the last observed interval; zero before the first interval or after merging.
    TDuration LastUpdateInterval;

    //! Durations of configured time windows; the decay time constant is half of each window.
    TEmaCounterWindowDurations<WindowCount> WindowDurations;
    //! Estimates of a rate over corresponding time windows.
    TEmaCounterWindowRates<WindowCount> WindowRates;

    explicit TEmaCounter(TEmaCounterWindowDurations<WindowCount> windowDurations);

    //! Set new value of counter, optionally providing a current timestamp.
    //! Monotonic updates at the same timestamp contribute to the same observed interval.
    //! Before the first interval, they only update the initial counter value.
    void Update(T newCount, TInstant newTimestamp = TInstant::Now());

    void Scale(double scaleFactor);

    //! Adds independent history after decaying both operands to |currentTimestamp|.
    //! Nonempty history advances even if the other operand is empty.
    //! Two empty counters remain uninitialized. The target time is clamped to the latest operand timestamp.
    void Merge(const TEmaCounter<T, WindowCount>& other, TInstant currentTimestamp);

    //! Returns the last observed EMA after at least one window of observation.
    std::optional<double> GetLastRate(int windowIndex) const;

    //! Assumes no increments after the last observation; does not change the counter.
    //! Earlier timestamps are clamped to the last observation.
    std::optional<double> GetDecayedRate(int windowIndex, TInstant currentTimestamp = TInstant::Now()) const;
};

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT

#define EMA_COUNTER_INL_H_
#include "ema_counter-inl.h"
#undef EMA_COUNTER_INL_H_
