#pragma once

#include <util/generic/string.h>

#include <variant>

namespace NKikimr::NReplication::NSchemeEvents {

struct TNotFound {
    TString Reason;
};

struct TTimeout {
    TString Reason;
};

struct TError {
    TString Reason;
    bool Retriable = false;
};

template <typename TValue>
using TAwaitResult = std::variant<TValue, TNotFound, TTimeout, TError>;

}
