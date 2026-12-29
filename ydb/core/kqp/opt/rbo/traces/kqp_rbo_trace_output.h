#pragma once

#include <memory>

namespace optimizer_trace {
class TraceOutput;
}

namespace NKikimr::NKqp {

class TRBOContext;
class TCompileTrace;
class TRBOTraceLog;

class TRBOTraceOutput {
public:
    static bool Requested(TCompileTrace* trace);
    explicit TRBOTraceOutput(TRBOContext& ctx);
    ~TRBOTraceOutput();

    TRBOTraceOutput(const TRBOTraceOutput&) = delete;
    TRBOTraceOutput& operator=(const TRBOTraceOutput&) = delete;

    void Flush();

private:
    TRBOTraceLog* Log = nullptr;
    std::unique_ptr<optimizer_trace::TraceOutput> Output;
};

} // namespace NKikimr::NKqp
