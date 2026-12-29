#include "kqp_rbo_trace_format.h"
#include "kqp_rbo_trace.h"

namespace NKikimr {
namespace NKqp {

std::string ToStdString(const TString& value) {
    return std::string(value.data(), value.size());
}

TString FormatInfoUnit(TInfoUnitId unit, TTraceBuildState& state) {
    return state.Bindings->prefix.empty() ? state.Registry.GetDebugName(unit) : state.BindName(unit).Token;
}

std::string JoinStrings(const std::vector<std::string>& items, const char* delimiter) {
    std::string text;
    for (size_t i = 0; i < items.size(); ++i) {
        if (i) text += delimiter;
        text += items[i];
    }
    return text;
}

} // namespace NKqp
} // namespace NKikimr
