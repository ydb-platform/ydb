#pragma once

#include <util/generic/fwd.h>

namespace NKikimrScheme {
class TEvDescribeSchemeResult;
}

namespace NKikimr::NSchemeShard {

TString FormatDescribeResult(const NKikimrScheme::TEvDescribeSchemeResult& record);

} // namespace NKikimr::NSchemeShard
