#pragma once

#include "defs.h"

namespace NKikimr {

class TVDiskContext;

IActor* CreateDiskResourcePublisher(TIntrusivePtr<TVDiskContext> vctx, TDuration interval, bool publishResourceValues);

} // namespace NKikimr
