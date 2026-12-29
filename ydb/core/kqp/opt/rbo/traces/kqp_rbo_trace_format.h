#pragma once

#include "../kqp_info_unit.h"

#include <cstddef>
#include <string>
#include <vector>
#include <util/string/builder.h>
#include <util/generic/string.h>
#include <util/generic/vector.h>

namespace NKikimr {
namespace NKqp {

struct TTraceBuildState;

std::string ToStdString(const TString& value);
TString FormatInfoUnit(TInfoUnitId unit, TTraceBuildState& state);

template <class TRange>
TString FormatInfoUnits(const TRange& units, TTraceBuildState& state) {
    TStringBuilder result;
    TStringBuf separator;
    for (const auto unit : units) {
        result << separator << FormatInfoUnit(unit, state);
        separator = ", ";
    }
    return result;
}

std::string JoinStrings(const std::vector<std::string>& items, const char* delimiter = ", ");

} // namespace NKqp
} // namespace NKikimr
