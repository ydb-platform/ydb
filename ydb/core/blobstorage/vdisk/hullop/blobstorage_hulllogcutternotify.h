#pragma once

#include "defs.h"

namespace NKikimr {

    ////////////////////////////////////////////////////////////////////////////
    // CreateHullLogCutterNotifier
    // It periodically notifies LogCutter about Hull first lsn to keep
    ////////////////////////////////////////////////////////////////////////////
    class TVDiskContext;
    using TVDiskContextPtr = TIntrusivePtr<TVDiskContext>;

    IActor* CreateHullLogCutterNotifier(
            const TVDiskContextPtr &vctx,
            const TActorId &logCutterId,
            std::function<ui64()> getFirstLsnToKeep);

} // NKikimr
