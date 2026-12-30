#include "working_time_counter.h"

namespace NKikimr::NPQ {

void TWorkingTimeCounter::ResetCounter() {
    WorkingTimeMicroSec.Reset();
    LastUpdateTimestamp = TInstant::Zero();
}

} // namespace NKikimr::NPQ
