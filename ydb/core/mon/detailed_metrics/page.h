#pragma once

#include <library/cpp/monlib/dynamic_counters/page.h>

namespace NKikimr::NDetailedMetrics {

    // Limits whole-service public exports. Explicit subgroup requests still support drill-down.
    class TDetailedCountersPage final : public NMonitoring::TDynamicCountersPage {
    public:
        TDetailedCountersPage(const TString& path, const TString& title, NMonitoring::TDynamicCounterPtr root,
            ui64 limit);

    private:
        void AcceptCounters(NMonitoring::TDynamicCounters& counters,
            NMonitoring::ICountableConsumer& consumer, TStringBuf serviceLabel) const override;

        const ui64 Limit;
        const NMonitoring::TDynamicCounters::TCounterPtr OversizedRollups;
    };

}
