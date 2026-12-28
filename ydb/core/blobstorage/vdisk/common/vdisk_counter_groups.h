#pragma once

#include <library/cpp/monlib/dynamic_counters/counters.h>

namespace NKikimr::NMonGroup {

    // Two roots instead of PDisk's visibility-only gating: this lets operators scrape the detailed
    // VDisk counters on demand while the regular service keeps its aggregates.
    struct TCounterGroups {
        NMonitoring::TDynamicCounterPtr Regular;
        NMonitoring::TDynamicCounterPtr Extended;

        TCounterGroups GetSubgroup(const TString& name, const TString& value) const {
            auto regular = Regular->GetSubgroup(name, value);
            return {regular, Regular == Extended ? regular : Extended->GetSubgroup(name, value)};
        }

        TCounterGroups ExtendedOnly() const {
            return {Extended, Extended};
        }
    };

} // namespace NKikimr::NMonGroup
