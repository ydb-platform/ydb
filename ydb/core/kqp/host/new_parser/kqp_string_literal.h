#pragma once

#include <util/generic/string.h>
#include <util/string/subst.h>

#include <optional>

namespace NKikimr::NKqp::NNewYql {

// Inside an @@ literal only a doubled delimiter is escaped.
inline std::optional<TString> TryDecodeMultilineString(const TString& text) {
    if (text.size() < 4 || !text.StartsWith("@@") || !text.EndsWith("@@")) {
        return std::nullopt;
    }
    TString content = text.substr(2, text.size() - 4);
    SubstGlobal(content, "@@@@", "@@");
    return content;
}

} // namespace NKikimr::NKqp::NNewYql
