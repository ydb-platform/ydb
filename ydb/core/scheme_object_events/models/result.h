#pragma once

#include <ydb/core/scheme_object_events/models/proto/events.pb.h>

#include <util/generic/string.h>

#include <variant>

namespace NKikimr::NSchemeObjectEvents {

struct TNotFound {
    TString Reason;
};

struct TSkip {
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

using TBuildResult = std::variant<NKikimrSchemeObjectEvents::TEvent, TSkip, TTimeout, TError>;

TString FormatBuildResult(const TBuildResult& result);

}
