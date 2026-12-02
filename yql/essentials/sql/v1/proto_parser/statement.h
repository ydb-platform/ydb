#pragma once

#include "reflection.h"

#include <google/protobuf/message.h>

#include <util/generic/string.h>

namespace NSQLTranslationV1 {

struct TStatementName {
    TString Internal;
    TString Human;

    static TStatementName FromAltDescription(const TString& alt);

    template <typename T>
    static TStatementName From(const T& node) {
        return FromAltDescription(AltDescription(node));
    }
};

} // namespace NSQLTranslationV1
