#pragma once

#include <util/generic/strbuf.h>
#include <util/generic/string.h>

namespace NYql::NUserData {

inline constexpr TStringBuf HomePath = "/home/";

inline TString MakeFullName(TStringBuf name) {
    return name.StartsWith('/') ? TString(name) : TString(HomePath) + name;
}

} // namespace NYql::NUserData
