#pragma once

#include <library/cpp/monlib/dynamic_counters/counters.h>
#include <library/cpp/threading/light_rw_lock/lightrwlock.h>

namespace NKikimr::NDetailedMetrics {
    struct TDatabaseCounters final : NMonitoring::TDynamicCounters {
        using TDynamicCounters::TDynamicCounters;
        // Serialize both report roles with rollup capture. On Linux a queued
        // writer prevents overlapping scrapes from keeping the processor waiting.
        TLightRWLock ReportLock;
        ui64 PublishedGeneration = 0; // protected by ReportLock
    };
}
