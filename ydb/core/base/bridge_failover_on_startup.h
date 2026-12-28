#pragma once

#include <util/generic/string.h>
#include <util/system/types.h>

namespace NKikimr {

    struct TBridgeFailoverOnStartup {
        TString FailedPile;
        TString NewPrimary;
        ui64 ExpectedGeneration;
    };

} // namespace NKikimr
