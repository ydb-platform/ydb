#ifndef EMA_COUNTER_INL_H_
#error "Direct inclusion of this file is not allowed, include ema_counter.h"
// For the sake of sane code completion.
#include "ema_counter.h"
#endif

namespace NYT {

////////////////////////////////////////////////////////////////////////////////

namespace NDetail {

double CalculateEmaDecayFactor(double timeDelta, TDuration windowDuration);

} // namespace NDetail

////////////////////////////////////////////////////////////////////////////////

template <typename T, int WindowCount>
    requires std::is_arithmetic_v<T>
TEmaCounter<T, WindowCount>::TEmaCounter(TEmaCounterWindowDurations<WindowCount> windowDurations)
    : WindowDurations(std::move(windowDurations))
    , WindowRates(WindowDurations.size())
{ }

template <typename T, int WindowCount>
    requires std::is_arithmetic_v<T>
void TEmaCounter<T, WindowCount>::Update(T newCount, TInstant newTimestamp)
{
    if (!LastTimestamp) {
        // Just set current value, we do not know enough information to deal with rates.
        Count = newCount;
        LastTimestamp = newTimestamp;
        StartTimestamp = newTimestamp;
        return;
    }

    if (newTimestamp < *LastTimestamp) {
        // Ignore obsolete update.
        return;
    }

    auto newInterval = newTimestamp > *LastTimestamp;
    if (newInterval) {
        LastUpdateInterval = newTimestamp - *LastTimestamp;
        ImmediateRate = 0.0;
    }

    auto countDelta = std::max(Count, newCount) - Count;
    Count = newCount;
    LastTimestamp = newTimestamp;
    if (!LastUpdateInterval) {
        return;
    }

    auto timeDelta = LastUpdateInterval.SecondsFloat();
    auto newRate = countDelta / timeDelta;
    ImmediateRate += newRate;

    // EMA update over a new observation interval Δt, with window duration W:
    //   λ = exp(−2 * Δt / W)
    //   EMA(t) = λ * EMA(t − Δt) + (1 − λ) · newRate
    for (int windowIndex = 0; windowIndex < std::ssize(WindowDurations); ++windowIndex) {
        auto decayFactor = NDetail::CalculateEmaDecayFactor(timeDelta, WindowDurations[windowIndex]);
        auto& rate = WindowRates[windowIndex];
        if (newInterval) {
            rate *= decayFactor;
        }
        rate += newRate * (1 - decayFactor);
    }
}

template <typename T, int WindowCount>
    requires std::is_arithmetic_v<T>
void TEmaCounter<T, WindowCount>::Scale(double scaleFactor)
{
    YT_VERIFY(std::isfinite(scaleFactor) && scaleFactor >= 0);

    if (!LastTimestamp || scaleFactor == 1.0) {
        return;
    }

    Count *= scaleFactor;
    ImmediateRate *= scaleFactor;

    for (auto& windowRate : WindowRates) {
        windowRate *= scaleFactor;
    }
}

template <typename T, int WindowCount>
    requires std::is_arithmetic_v<T>
void TEmaCounter<T, WindowCount>::Merge(const TEmaCounter<T, WindowCount>& other, TInstant currentTimestamp)
{
    YT_VERIFY(WindowDurations == other.WindowDurations);

    if (!LastTimestamp && !other.LastTimestamp) {
        return;
    }

    currentTimestamp = std::max({
        currentTimestamp,
        LastTimestamp.value_or(currentTimestamp),
        other.LastTimestamp.value_or(currentTimestamp),
    });

    auto timeDelta = (currentTimestamp - LastTimestamp.value_or(currentTimestamp)).SecondsFloat();
    auto otherTimeDelta = (currentTimestamp - other.LastTimestamp.value_or(currentTimestamp)).SecondsFloat();

    // EMA(t) = EMA1 * exp(−2 * (T − t1) / W) + EMA2 * exp(−2 * (T − t2) / W)
    for (int index = 0; index < std::ssize(WindowDurations); ++index) {
        WindowRates[index] =
            WindowRates[index] * NDetail::CalculateEmaDecayFactor(timeDelta, WindowDurations[index]) +
            other.WindowRates[index] * NDetail::CalculateEmaDecayFactor(otherTimeDelta, WindowDurations[index]);
    }

    Count += other.Count;
    StartTimestamp = std::max(StartTimestamp, other.StartTimestamp);

    LastTimestamp = currentTimestamp;
    LastUpdateInterval = TDuration::Zero();
    ImmediateRate = 0.0;
}

template <typename T, int WindowCount>
    requires std::is_arithmetic_v<T>
std::optional<double> TEmaCounter<T, WindowCount>::GetLastRate(int windowIndex) const
{
    if (!LastTimestamp) {
        return {};
    }

    return GetDecayedRate(windowIndex, *LastTimestamp);
}

template <typename T, int WindowCount>
    requires std::is_arithmetic_v<T>
std::optional<double> TEmaCounter<T, WindowCount>::GetDecayedRate(int windowIndex, TInstant currentTimestamp) const
{
    YT_VERIFY(0 <= windowIndex && windowIndex < std::ssize(WindowDurations));

    if (!StartTimestamp) {
        return {};
    }

    currentTimestamp = std::max(currentTimestamp, *LastTimestamp);

    if (*StartTimestamp + WindowDurations[windowIndex] > currentTimestamp) {
        return {};
    }

    auto timeDelta = (currentTimestamp - *LastTimestamp).SecondsFloat();
    return WindowRates[windowIndex] * NDetail::CalculateEmaDecayFactor(timeDelta, WindowDurations[windowIndex]);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NYT
