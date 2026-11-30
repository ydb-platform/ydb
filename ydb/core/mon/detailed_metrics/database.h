#pragma once

#include <library/cpp/monlib/dynamic_counters/counters.h>
#include <util/system/rwlock.h>

namespace NKikimr::NDetailedMetrics {
    struct TDatabaseCounters final : NMonitoring::TDynamicCounters {
        using TDynamicCounters::TDynamicCounters;
        // A report can add one role and retire another. Readers take the lock
        // only while collecting this database, never while encoding or sending.
        mutable TRWMutex ReportLock;
        ui64 PublishedGeneration = 0; // protected by ReportLock
    };
}
