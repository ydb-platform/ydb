#pragma once

#include <ydb/library/actors/core/actor.h>
#include <library/cpp/monlib/dynamic_counters/counters.h>

namespace NKikimr::NInMemoryMetricsMonitoring {
    inline constexpr TStringBuf DynamicCountersPrefix = "monium.";

    NActors::IActor* CreateCounterSampler(TIntrusivePtr<::NMonitoring::TDynamicCounters> counters);
}
