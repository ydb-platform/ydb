#pragma once
#include <library/cpp/monlib/dynamic_counters/page.h>

namespace NKikimr::NDetailedMetrics {
    TIntrusivePtr<NMonitoring::TDynamicCountersPage> MakeDetailedCountersPage(const TString& path, const TString& title,
        NMonitoring::TDynamicCounterPtr root, ui64 limit);
}
