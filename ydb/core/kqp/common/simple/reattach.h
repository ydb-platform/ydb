#pragma once

#include <util/datetime/base.h>
#include <util/system/types.h>

namespace NKikimr::NKqp {

// Bounds how long a caller keeps asking one shard; otherwise a peer that dies repeatedly
// reopens a window on every delivery problem and the query never fails.
static constexpr ui32 MaxReattachWindows = 3;

struct TReattachInfo {
    TDuration Delay;
    TInstant Deadline;
    bool Reattaching = false;
    ui32 WindowsLeft = MaxReattachWindows;
};

bool ShouldReattach(TInstant now, TReattachInfo& reattachInfo);

}
