#pragma once

#include <util/generic/string.h>

namespace NKikimr::NKqp::NBench {

struct TRunResult {
    ui64 FinishedNs;
    TString Signature;
};

ui64 NowNs();
TRunResult Run(const TString& caseName, const TString& payload, bool snapshot, bool verify);

} // namespace NKikimr::NKqp::NBench
