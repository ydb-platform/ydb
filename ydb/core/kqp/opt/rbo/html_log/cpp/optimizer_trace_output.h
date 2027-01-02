#pragma once

#include "optimizer_trace.h"

#include <functional>
#include <memory>
#include <string>
#include <string_view>

namespace optimizer_trace {

// Both the file and preview commit at the same tile boundaries. Record is
// the only event with a body. An abandoned part never sends Complete.
enum class TraceEvent { Begin, Record, Checkpoint, Complete };
using TraceObserver = std::function<bool(TraceEvent, std::string_view)>;

struct TraceOutputOptions {
    std::string output;
    std::string fallbackSuffix;
    int brotliQuality = 1;
    // Backpressure on this secondary destination never stops a file capture.
    TraceObserver observer;
    std::string httpTitle = "Optimizer Trace";
    std::string emptyHttpMessage = "Optimizer trace is not flushed yet. Refreshing...";
    std::string httpThreadNamePrefix = "optimizer-trace";
};

class TraceOutput {
public:
    explicit TraceOutput(TraceOutputOptions options);
    ~TraceOutput();

    TraceOutput(const TraceOutput&) = delete;
    TraceOutput& operator=(const TraceOutput&) = delete;
    TraceOutput(TraceOutput&&) noexcept;
    TraceOutput& operator=(TraceOutput&&) noexcept;

    bool isOpen() const;
    bool httpMode() const;
    const std::string& output() const;
    std::string traceUrl() const;
    const std::string& error() const;

    Result begin(TraceMetadata metadata);
    Result submit(const std::string& stage, Tile tile);
    Result finish();

private:
    struct Impl;
    std::unique_ptr<Impl> Impl_;
};

std::string MakeDefaultTraceTitle();

} // namespace optimizer_trace
