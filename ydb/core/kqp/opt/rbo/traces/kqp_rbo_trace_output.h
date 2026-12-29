#pragma once

#include <memory>

namespace optimizer_trace {
class TraceOutput;
}

namespace NKikimr::NKqp {

class TRBOContext;
struct TRboTraceRequest;
class TRBOTraceLog;

class TRBOTraceOutput {
public:
    static bool Requested(const std::shared_ptr<const TRboTraceRequest>& request);
    TRBOTraceOutput(TRBOContext& ctx, const std::shared_ptr<const TRboTraceRequest>& request);
    ~TRBOTraceOutput();

    TRBOTraceOutput(const TRBOTraceOutput&) = delete;
    TRBOTraceOutput& operator=(const TRBOTraceOutput&) = delete;

    void Flush();

private:
    TRBOTraceLog* Log = nullptr;
    std::unique_ptr<optimizer_trace::TraceOutput> Output;
};

} // namespace NKikimr::NKqp
