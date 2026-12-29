#pragma once

#include <util/generic/string.h>
#include <util/system/env.h>

#include <functional>
#include <string_view>

namespace optimizer_trace {
enum class TraceEvent;
}

namespace NKikimr::NKqp {

// An immutable request belongs to a single compilation, including async resumes.
// A missing request allows standalone optimizers to use the environment.
// An explicit empty request suppresses capture for this query.
struct TRboTraceRequest {
    TString File;
    bool ForceTypes = false;
    TString Query;
    std::function<bool(optimizer_trace::TraceEvent, std::string_view)> Observer;

    bool Enabled() const {
        return !File.empty() || Observer;
    }

    static TRboTraceRequest FromEnvironment() {
        TRboTraceRequest request;
        request.File = GetEnv("NEW_RBO_LOG");
        if (request.File) {
            request.ForceTypes = GetEnv("NEW_RBO_LOG_TYPES") == "1";
        }
        return request;
    }
};

} // namespace NKikimr::NKqp
