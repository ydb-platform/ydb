#include "ema_counter.h"

namespace NYT {
namespace NDetail {

////////////////////////////////////////////////////////////////////////////////

double CalculateEmaDecayFactor(double timeDelta, TDuration windowDuration)
{
    auto tau = windowDuration.SecondsFloat() / 2.0;
    return std::exp(-timeDelta / tau);
}

////////////////////////////////////////////////////////////////////////////////

} // namespace NDetail
} // namespace NYT
