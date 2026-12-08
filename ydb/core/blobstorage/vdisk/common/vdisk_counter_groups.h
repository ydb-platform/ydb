#pragma once

#include <library/cpp/monlib/dynamic_counters/counters.h>

namespace NKikimr::NMonGroup {

    struct TCounterGroups {
        NMonitoring::TDynamicCounterPtr Regular;
        NMonitoring::TDynamicCounterPtr Extended;

        TCounterGroups GetSubgroup(const TString& name, const TString& value) const {
            return {Regular->GetSubgroup(name, value), Extended->GetSubgroup(name, value)};
        }
    };

} // namespace NKikimr::NMonGroup
